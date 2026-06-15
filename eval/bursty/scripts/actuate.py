#!/usr/bin/env python3
"""Apply phase-aligned cgroup quota or Cloud Hypervisor hotplug changes."""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from pathlib import Path


def parse_key_values(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    if not path.exists():
        return values
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        values[key.strip()] = value.strip()
    return values


def parse_schedule(raw: str) -> list[tuple[float, int]]:
    out: list[tuple[float, int]] = []
    for item in raw.split(","):
        item = item.strip()
        if not item:
            continue
        if ":" not in item:
            raise ValueError(f"invalid schedule item {item!r}; expected OFFSET:CORES")
        offset, cores = item.split(":", 1)
        out.append((float(offset), int(cores)))
    if not out or out[0][0] != 0:
        raise ValueError("schedule must start with 0:<cores>")
    return sorted(out, key=lambda pair: pair[0])


def run_sudo(
    args: list[str], input_text: str | None = None, check: bool = True
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["sudo", "-n", *args],
        input=input_text,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=check,
    )


def write_text_privileged(path: Path, text: str) -> None:
    try:
        path.write_text(text, encoding="utf-8")
        return
    except PermissionError:
        pass
    result = run_sudo(["tee", str(path)], input_text=text, check=False)
    if result.returncode != 0:
        raise RuntimeError(f"write {path} failed: {result.stderr.strip()}")


def mkdir_privileged(path: Path) -> None:
    try:
        path.mkdir(parents=True, exist_ok=True)
        return
    except PermissionError:
        pass
    result = run_sudo(["mkdir", "-p", str(path)], check=False)
    if result.returncode != 0:
        raise RuntimeError(f"mkdir {path} failed: {result.stderr.strip()}")


def rmdir_privileged(path: Path) -> None:
    for _ in range(100):
        try:
            path.rmdir()
            return
        except (PermissionError, OSError):
            pass
        result = run_sudo(["rmdir", str(path)], check=False)
        if result.returncode == 0 or not path.exists():
            return
        time.sleep(0.1)
    raise RuntimeError(f"rmdir {path} failed; cgroup may still contain processes")


def wait_for_empty_cgroup(group: Path, timeout_s: float) -> None:
    deadline = time.monotonic() + timeout_s
    procs = group / "cgroup.procs"
    while time.monotonic() < deadline:
        try:
            if not procs.read_text(encoding="utf-8").strip():
                return
        except OSError:
            return
        time.sleep(0.05)


def reset_cgroup(group: Path) -> None:
    try:
        write_text_privileged(group / "cpu.max", "max 100000\n")
    except RuntimeError:
        pass


def cleanup_cgroup(group: Path, wait_s: float, remove: bool) -> None:
    reset_cgroup(group)
    if not remove:
        return
    wait_for_empty_cgroup(group, wait_s)
    rmdir_privileged(group)


def enable_controller(parent: Path, controller: str) -> None:
    control = parent / "cgroup.subtree_control"
    if control.exists():
        try:
            write_text_privileged(control, f"+{controller}\n")
        except RuntimeError:
            # The subsequent cpu.max write is the real pass/fail signal.
            pass


def find_cmdline_pids(pattern: str) -> list[int]:
    if not pattern or pattern == "disabled":
        return []
    pids: list[int] = []
    for proc in Path("/proc").iterdir():
        if not proc.name.isdigit():
            continue
        try:
            cmdline = (proc / "cmdline").read_bytes().replace(b"\0", b" ").decode(
                "utf-8", errors="ignore"
            )
        except OSError:
            continue
        if pattern in cmdline:
            pids.append(int(proc.name))
    return pids


def resolve_pids(
    ready_file: Path,
    run_env_file: Path,
    pid_key: str,
    include_run_env_pattern: list[str],
    require_run_env_pattern: list[str],
) -> tuple[set[int], dict[str, str], dict[str, str]]:
    ready = parse_key_values(ready_file)
    run_env = parse_key_values(run_env_file)
    pid_raw = ready.get(pid_key)
    if not pid_raw or not pid_raw.isdigit():
        raise RuntimeError(f"{ready_file} did not contain numeric {pid_key}")
    pids = {int(pid_raw)}
    for key in include_run_env_pattern:
        pids.update(find_cmdline_pids(run_env.get(key, "")))
    for key in require_run_env_pattern:
        pattern = run_env.get(key, "")
        found = find_cmdline_pids(pattern)
        if not found:
            raise RuntimeError(f"no process cmdline matched required run-env key {key}")
        pids.update(found)
    return pids, ready, run_env


def schedules_same_offsets(
    left: list[tuple[float, int]], right: list[tuple[float, int]]
) -> bool:
    return len(left) == len(right) and all(a[0] == b[0] for a, b in zip(left, right))


def log_event(path: Path, event: dict[str, object]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as f:
        f.write(json.dumps(event, sort_keys=True) + "\n")


def touch(path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.touch()


def wait_until(start_mono: float, offset_s: float) -> None:
    target = start_mono + offset_s
    while True:
        sleep_s = target - time.monotonic()
        if sleep_s <= 0:
            return
        time.sleep(sleep_s)


def wait_for_path(path: Path, timeout_s: float) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if path.exists():
            return
        time.sleep(0.001)
    raise RuntimeError(f"timed out waiting for {path}")


def release_start_barriers(
    start_files: list[Path],
    started_files: list[Path],
    started_timeout_s: float,
    phase_start_slack_s: float,
) -> float:
    for path in start_files:
        touch(path)
    for path in started_files:
        wait_for_path(path, started_timeout_s)
    if phase_start_slack_s > 0:
        time.sleep(phase_start_slack_s)
    return time.monotonic()


def cgroup_mode(args: argparse.Namespace) -> int:
    pids, _, _ = resolve_pids(
        args.ready_file,
        args.run_env,
        args.pid_key,
        args.include_run_env_pattern,
        args.require_run_env_pattern,
    )

    cgroup_root = Path("/sys/fs/cgroup")
    parent = cgroup_root / "hyperflux-bursty"
    group = parent / args.cgroup_name
    enable_controller(cgroup_root, "cpu")
    mkdir_privileged(parent)
    enable_controller(parent, "cpu")
    mkdir_privileged(group)

    try:
        for pid in sorted(pids):
            write_text_privileged(group / "cgroup.procs", f"{pid}\n")

        schedule = parse_schedule(args.schedule)
        start_mono: float | None = None
        for idx, (offset_s, cores) in enumerate(schedule):
            if idx > 0:
                assert start_mono is not None
                wait_until(start_mono, offset_s)
            quota_us = cores * args.period_us
            write_text_privileged(group / "cpu.max", f"{quota_us} {args.period_us}\n")
            log_event(
                args.events,
                {
                    "mode": "cgroup",
                    "event_index": idx,
                    "offset_s": offset_s,
                    "target_cores": cores,
                    "quota_us": quota_us,
                    "period_us": args.period_us,
                    "pids": sorted(pids),
                    "monotonic_ns": time.monotonic_ns(),
                },
            )
            if idx == 0:
                started_files = [args.started_file] if args.started_file else []
                start_mono = release_start_barriers(
                    [args.start_file],
                    started_files,
                    args.started_timeout_s,
                    args.phase_start_slack_s,
                )
                log_event(
                    args.events,
                    {
                        "mode": "cgroup",
                        "event": "phase-clock-start",
                        "monotonic_ns": time.monotonic_ns(),
                        "started_files": [str(path) for path in started_files],
                        "phase_start_slack_s": args.phase_start_slack_s,
                    },
                )
        if args.hold_s is not None and start_mono is not None:
            wait_until(start_mono, args.hold_s)
    finally:
        cleanup_cgroup(group, args.cleanup_wait_s, args.cleanup_mode == "remove")
    return 0


def paired_cgroup_mode(args: argparse.Namespace) -> int:
    lc_pids, _, _ = resolve_pids(
        args.lc_ready_file,
        args.lc_run_env,
        args.lc_pid_key,
        args.lc_include_run_env_pattern,
        args.lc_require_run_env_pattern,
    )
    be_pids, _, _ = resolve_pids(
        args.be_ready_file,
        args.be_run_env,
        args.be_pid_key,
        args.be_include_run_env_pattern,
        args.be_require_run_env_pattern,
    )
    lc_schedule = parse_schedule(args.lc_schedule)
    be_schedule = parse_schedule(args.be_schedule)
    if not schedules_same_offsets(lc_schedule, be_schedule):
        raise RuntimeError("LC and BE schedules must have identical offsets")

    cgroup_root = Path("/sys/fs/cgroup")
    parent = cgroup_root / "hyperflux-bursty"
    lc_group = parent / args.lc_cgroup_name
    be_group = parent / args.be_cgroup_name
    enable_controller(cgroup_root, "cpu")
    mkdir_privileged(parent)
    enable_controller(parent, "cpu")
    mkdir_privileged(lc_group)
    mkdir_privileged(be_group)

    prev_lc: int | None = None
    prev_be: int | None = None
    try:
        for pid in sorted(lc_pids):
            write_text_privileged(lc_group / "cgroup.procs", f"{pid}\n")
        for pid in sorted(be_pids):
            write_text_privileged(be_group / "cgroup.procs", f"{pid}\n")

        start_mono: float | None = None
        for idx, ((offset_s, lc_cores), (_, be_cores)) in enumerate(
            zip(lc_schedule, be_schedule)
        ):
            if idx > 0:
                assert start_mono is not None
                wait_until(start_mono, offset_s)
            updates = [
                ("lc", lc_group, lc_cores, prev_lc),
                ("be", be_group, be_cores, prev_be),
            ]
            updates.sort(
                key=lambda item: (
                    0
                    if item[3] is None
                    else item[2] - item[3],
                    0 if item[0] == "lc" else 1,
                )
            )
            for _, group, cores, _ in updates:
                write_text_privileged(
                    group / "cpu.max", f"{cores * args.period_us} {args.period_us}\n"
                )
            prev_lc = lc_cores
            prev_be = be_cores
            log_event(
                args.events,
                {
                    "mode": "paired-cgroup",
                    "event_index": idx,
                    "offset_s": offset_s,
                    "lc_target_cores": lc_cores,
                    "be_target_cores": be_cores,
                    "lc_quota_us": lc_cores * args.period_us,
                    "be_quota_us": be_cores * args.period_us,
                    "period_us": args.period_us,
                    "lc_pids": sorted(lc_pids),
                    "be_pids": sorted(be_pids),
                    "monotonic_ns": time.monotonic_ns(),
                },
            )
            if idx == 0:
                started_files = [
                    path
                    for path in (args.lc_started_file, args.be_started_file)
                    if path is not None
                ]
                start_mono = release_start_barriers(
                    [args.lc_start_file, args.be_start_file],
                    started_files,
                    args.started_timeout_s,
                    args.phase_start_slack_s,
                )
                log_event(
                    args.events,
                    {
                        "mode": "paired-cgroup",
                        "event": "phase-clock-start",
                        "monotonic_ns": time.monotonic_ns(),
                        "started_files": [str(path) for path in started_files],
                        "phase_start_slack_s": args.phase_start_slack_s,
                    },
                )
        if args.hold_s is not None and start_mono is not None:
            wait_until(start_mono, args.hold_s)
    finally:
        for group in (lc_group, be_group):
            cleanup_cgroup(group, args.cleanup_wait_s, args.cleanup_mode == "remove")
    return 0


def cleanup_cgroups_mode(args: argparse.Namespace) -> int:
    parent = Path("/sys/fs/cgroup") / "hyperflux-bursty"
    for name in args.cgroup_name:
        cleanup_cgroup(parent / name, args.cleanup_wait_s, True)
    return 0


def ch_resize(
    api_socket: Path, target_vcpus: int, attempts: int = 5, retry_s: float = 0.1
) -> int:
    errors: list[str] = []
    before = time.monotonic_ns()
    for attempt in range(1, max(1, attempts) + 1):
        result = subprocess.run(
            [
                "curl",
                "--silent",
                "--show-error",
                "--fail",
                "--connect-timeout",
                "2",
                "--max-time",
                "10",
                "--unix-socket",
                str(api_socket),
                "-X",
                "PUT",
                "http://localhost/api/v1/vm.resize",
                "-H",
                "Content-Type: application/json",
                "-d",
                json.dumps({"desired_vcpus": target_vcpus}),
                "-o",
                "/dev/null",
            ],
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        after = time.monotonic_ns()
        if result.returncode == 0:
            return after - before
        detail = result.stderr.strip() or result.stdout.strip() or "no curl output"
        errors.append(f"attempt {attempt}: {detail}")
        if attempt < max(1, attempts):
            time.sleep(retry_s)
    raise RuntimeError(
        f"Cloud Hypervisor resize to {target_vcpus} failed after {max(1, attempts)} "
        f"attempt(s): {'; '.join(errors)}"
    )


def hotplug_mode(args: argparse.Namespace) -> int:
    run_env = parse_key_values(args.run_env)
    api_socket_raw = run_env.get(args.api_socket_key)
    if not api_socket_raw or api_socket_raw == "disabled":
        raise RuntimeError(f"{args.run_env} did not contain {args.api_socket_key}")
    api_socket = Path(api_socket_raw)
    boot_vcpus_raw = run_env.get("cloud_hypervisor_vcpus", "")
    boot_vcpus = int(boot_vcpus_raw) if boot_vcpus_raw.isdigit() else None

    start_mono: float | None = None
    for idx, (offset_s, cores) in enumerate(parse_schedule(args.schedule)):
        if idx > 0:
            assert start_mono is not None
            wait_until(start_mono, offset_s)
        if idx == 0:
            if boot_vcpus is not None and boot_vcpus != cores:
                api_ns = ch_resize(api_socket, cores, args.resize_attempts, args.resize_retry_s)
                operation = "initial-resize"
            else:
                api_ns = 0
                operation = "boot-state"
        else:
            api_ns = ch_resize(api_socket, cores, args.resize_attempts, args.resize_retry_s)
            operation = "resize"
        log_event(
            args.events,
            {
                "mode": "cloud-hypervisor-hotplug",
                "operation": operation,
                "event_index": idx,
                "offset_s": offset_s,
                "target_cores": cores,
                "api_ns": api_ns,
                "api_socket": str(api_socket),
                "monotonic_ns": time.monotonic_ns(),
            },
        )
        if idx == 0:
            started_files = [args.started_file] if args.started_file else []
            start_mono = release_start_barriers(
                [args.start_file],
                started_files,
                args.started_timeout_s,
                args.phase_start_slack_s,
            )
            log_event(
                args.events,
                {
                    "mode": "cloud-hypervisor-hotplug",
                    "event": "phase-clock-start",
                    "monotonic_ns": time.monotonic_ns(),
                    "started_files": [str(path) for path in started_files],
                    "phase_start_slack_s": args.phase_start_slack_s,
                },
            )
    return 0


def paired_hotplug_mode(args: argparse.Namespace) -> int:
    lc_run_env = parse_key_values(args.lc_run_env)
    be_run_env = parse_key_values(args.be_run_env)
    lc_api_socket_raw = lc_run_env.get(args.lc_api_socket_key)
    be_api_socket_raw = be_run_env.get(args.be_api_socket_key)
    if not lc_api_socket_raw or lc_api_socket_raw == "disabled":
        raise RuntimeError(f"{args.lc_run_env} did not contain {args.lc_api_socket_key}")
    if not be_api_socket_raw or be_api_socket_raw == "disabled":
        raise RuntimeError(f"{args.be_run_env} did not contain {args.be_api_socket_key}")
    lc_api_socket = Path(lc_api_socket_raw)
    be_api_socket = Path(be_api_socket_raw)
    lc_boot_raw = lc_run_env.get("cloud_hypervisor_vcpus", "")
    be_boot_raw = be_run_env.get("cloud_hypervisor_vcpus", "")
    lc_prev = int(lc_boot_raw) if lc_boot_raw.isdigit() else None
    be_prev = int(be_boot_raw) if be_boot_raw.isdigit() else None
    lc_schedule = parse_schedule(args.lc_schedule)
    be_schedule = parse_schedule(args.be_schedule)
    if not schedules_same_offsets(lc_schedule, be_schedule):
        raise RuntimeError("LC and BE schedules must have identical offsets")

    start_mono: float | None = None
    for idx, ((offset_s, lc_cores), (_, be_cores)) in enumerate(
        zip(lc_schedule, be_schedule)
    ):
        if idx > 0:
            assert start_mono is not None
            wait_until(start_mono, offset_s)
        operations = [
            ("lc", lc_api_socket, lc_cores, lc_prev),
            ("be", be_api_socket, be_cores, be_prev),
        ]
        operations.sort(
            key=lambda item: (
                0 if item[3] is None else item[2] - item[3],
                0 if item[0] == "lc" else 1,
            )
        )
        for role, api_socket, cores, prev in operations:
            if prev == cores:
                api_ns = 0
                operation = "boot-state" if idx == 0 else "noop"
            else:
                api_ns = ch_resize(
                    api_socket, cores, args.resize_attempts, args.resize_retry_s
                )
                operation = "initial-resize" if idx == 0 else "resize"
            log_event(
                args.events,
                {
                    "mode": "paired-cloud-hypervisor-hotplug",
                    "role": role,
                    "operation": operation,
                    "event_index": idx,
                    "offset_s": offset_s,
                    "target_cores": cores,
                    "previous_cores": prev,
                    "api_ns": api_ns,
                    "api_socket": str(api_socket),
                    "monotonic_ns": time.monotonic_ns(),
                },
            )
        lc_prev = lc_cores
        be_prev = be_cores
        if idx == 0:
            started_files = [
                path
                for path in (args.lc_started_file, args.be_started_file)
                if path is not None
            ]
            start_mono = release_start_barriers(
                [args.lc_start_file, args.be_start_file],
                started_files,
                args.started_timeout_s,
                args.phase_start_slack_s,
            )
            log_event(
                args.events,
                {
                    "mode": "paired-cloud-hypervisor-hotplug",
                    "event": "phase-clock-start",
                    "monotonic_ns": time.monotonic_ns(),
                    "started_files": [str(path) for path in started_files],
                    "phase_start_slack_s": args.phase_start_slack_s,
                },
            )
    return 0


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="mode", required=True)

    def common(p: argparse.ArgumentParser) -> None:
        p.add_argument("--ready-file", required=True, type=Path)
        p.add_argument("--run-env", required=True, type=Path)
        p.add_argument("--events", required=True, type=Path)
        p.add_argument("--start-file", required=True, type=Path)
        p.add_argument("--started-file", type=Path)
        p.add_argument("--schedule", required=True)
        p.add_argument("--started-timeout-s", type=float, default=120.0)
        p.add_argument("--phase-start-slack-s", type=float, default=0.002)

    cgroup = sub.add_parser("cgroup", help="apply cgroup v2 cpu.max changes")
    common(cgroup)
    cgroup.add_argument("--pid-key", required=True)
    cgroup.add_argument("--include-run-env-pattern", action="append", default=[])
    cgroup.add_argument("--require-run-env-pattern", action="append", default=[])
    cgroup.add_argument("--cgroup-name", required=True)
    cgroup.add_argument("--period-us", type=int, default=100000)
    cgroup.add_argument("--hold-s", type=float)
    cgroup.add_argument("--cleanup-wait-s", type=float, default=10.0)
    cgroup.add_argument("--cleanup-mode", choices=("remove", "reset"), default="remove")

    hotplug = sub.add_parser("hotplug", help="apply Cloud Hypervisor /vm.resize changes")
    common(hotplug)
    hotplug.add_argument("--api-socket-key", default="cloud_hypervisor_api_socket")
    hotplug.add_argument("--resize-attempts", type=int, default=5)
    hotplug.add_argument("--resize-retry-s", type=float, default=0.1)

    paired_cgroup = sub.add_parser(
        "paired-cgroup", help="apply paired LC/BE cgroup v2 cpu.max changes"
    )
    paired_cgroup.add_argument("--events", required=True, type=Path)
    paired_cgroup.add_argument("--lc-ready-file", required=True, type=Path)
    paired_cgroup.add_argument("--lc-run-env", required=True, type=Path)
    paired_cgroup.add_argument("--lc-start-file", required=True, type=Path)
    paired_cgroup.add_argument("--lc-started-file", type=Path)
    paired_cgroup.add_argument("--lc-schedule", required=True)
    paired_cgroup.add_argument("--lc-pid-key", required=True)
    paired_cgroup.add_argument("--lc-include-run-env-pattern", action="append", default=[])
    paired_cgroup.add_argument("--lc-require-run-env-pattern", action="append", default=[])
    paired_cgroup.add_argument("--lc-cgroup-name", required=True)
    paired_cgroup.add_argument("--be-ready-file", required=True, type=Path)
    paired_cgroup.add_argument("--be-run-env", required=True, type=Path)
    paired_cgroup.add_argument("--be-start-file", required=True, type=Path)
    paired_cgroup.add_argument("--be-started-file", type=Path)
    paired_cgroup.add_argument("--be-schedule", required=True)
    paired_cgroup.add_argument("--be-pid-key", required=True)
    paired_cgroup.add_argument("--be-include-run-env-pattern", action="append", default=[])
    paired_cgroup.add_argument("--be-require-run-env-pattern", action="append", default=[])
    paired_cgroup.add_argument("--be-cgroup-name", required=True)
    paired_cgroup.add_argument("--period-us", type=int, default=100000)
    paired_cgroup.add_argument("--hold-s", type=float)
    paired_cgroup.add_argument("--started-timeout-s", type=float, default=120.0)
    paired_cgroup.add_argument("--phase-start-slack-s", type=float, default=0.002)
    paired_cgroup.add_argument("--cleanup-wait-s", type=float, default=10.0)
    paired_cgroup.add_argument(
        "--cleanup-mode", choices=("remove", "reset"), default="remove"
    )

    paired_hotplug = sub.add_parser(
        "paired-hotplug", help="apply paired Cloud Hypervisor /vm.resize changes"
    )
    paired_hotplug.add_argument("--events", required=True, type=Path)
    paired_hotplug.add_argument("--lc-run-env", required=True, type=Path)
    paired_hotplug.add_argument("--lc-start-file", required=True, type=Path)
    paired_hotplug.add_argument("--lc-started-file", type=Path)
    paired_hotplug.add_argument("--lc-schedule", required=True)
    paired_hotplug.add_argument("--lc-api-socket-key", default="cloud_hypervisor_api_socket")
    paired_hotplug.add_argument("--be-run-env", required=True, type=Path)
    paired_hotplug.add_argument("--be-start-file", required=True, type=Path)
    paired_hotplug.add_argument("--be-started-file", type=Path)
    paired_hotplug.add_argument("--be-schedule", required=True)
    paired_hotplug.add_argument("--be-api-socket-key", default="cloud_hypervisor_api_socket")
    paired_hotplug.add_argument("--resize-attempts", type=int, default=5)
    paired_hotplug.add_argument("--resize-retry-s", type=float, default=0.1)
    paired_hotplug.add_argument("--started-timeout-s", type=float, default=120.0)
    paired_hotplug.add_argument("--phase-start-slack-s", type=float, default=0.002)

    cleanup_cgroups = sub.add_parser(
        "cleanup-cgroups", help="reset and remove bursty cgroups after VM exit"
    )
    cleanup_cgroups.add_argument("--cgroup-name", action="append", required=True)
    cleanup_cgroups.add_argument("--cleanup-wait-s", type=float, default=10.0)
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    try:
        if args.mode == "cgroup":
            return cgroup_mode(args)
        if args.mode == "hotplug":
            return hotplug_mode(args)
        if args.mode == "paired-cgroup":
            return paired_cgroup_mode(args)
        if args.mode == "paired-hotplug":
            return paired_hotplug_mode(args)
        if args.mode == "cleanup-cgroups":
            return cleanup_cgroups_mode(args)
    except Exception as exc:
        print(f"actuate.py: ERROR: {exc}", file=sys.stderr)
        return 1
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
