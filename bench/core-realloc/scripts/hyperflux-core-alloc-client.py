#!/usr/bin/env python3
"""Measure HyperFlux vCPU schedule/deschedule latency over Fluxion's socket."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import socket
import sys
import time
from pathlib import Path
from typing import Any


WORKLOADS = {
    "yielding": ("park_timing_probe", "park_timing_probe: ready"),
    "non-yielding": ("forced_preempt_probe", "forced_preempt_probe: busy loop active"),
}


class BenchmarkError(RuntimeError):
    pass


class FluxionClient:
    def __init__(self, socket_path: Path, timeout_s: float) -> None:
        self.socket_path = socket_path
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(timeout_s)
        self.sock.connect(str(socket_path))
        self.reader = self.sock.makefile("rb")
        self.writer = self.sock.makefile("wb")

    def close(self) -> None:
        try:
            self.writer.close()
        finally:
            try:
                self.reader.close()
            finally:
                self.sock.close()

    def send(self, cmd: dict[str, Any]) -> dict[str, Any]:
        encoded = (json.dumps(cmd, separators=(",", ":")) + "\n").encode()
        self.writer.write(encoded)
        self.writer.flush()
        line = self.reader.readline()
        if not line:
            raise BenchmarkError(f"Fluxion closed the socket while handling {cmd['cmd']}")
        try:
            return json.loads(line)
        except json.JSONDecodeError as exc:
            raise BenchmarkError(f"invalid JSON response to {cmd['cmd']}: {line!r}") from exc

    def checked(self, cmd: dict[str, Any]) -> dict[str, Any]:
        response = self.send(cmd)
        if not response.get("success", False):
            message = response.get("message", "unknown error")
            raise BenchmarkError(f"{cmd['cmd']} failed: {message}")
        return response


def positive_int(value: str) -> int:
    parsed = int(value)
    if parsed <= 0:
        raise argparse.ArgumentTypeError("must be > 0")
    return parsed


def nonnegative_int(value: str) -> int:
    parsed = int(value)
    if parsed < 0:
        raise argparse.ArgumentTypeError("must be >= 0")
    return parsed


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--socket", type=Path, required=True)
    parser.add_argument("--probe", type=Path, required=True)
    parser.add_argument("--workload", choices=WORKLOADS, required=True)
    parser.add_argument("--out-root", type=Path, required=True)
    parser.add_argument("--backend", default="hyperflux")
    parser.add_argument("--iterations", type=positive_int, default=100)
    parser.add_argument("--warmup-iterations", type=nonnegative_int, default=5)
    parser.add_argument("--vcpus", type=positive_int, default=1)
    parser.add_argument("--memory-mb", type=positive_int, default=64)
    parser.add_argument("--spinning-vcpus", type=nonnegative_int, default=1)
    parser.add_argument("--target-vcpu", type=nonnegative_int, default=0)
    parser.add_argument("--boot-core", type=int)
    parser.add_argument("--wake-core", type=int)
    parser.add_argument("--timeout-seconds", type=float, default=10.0)
    parser.add_argument("--settle-us", type=nonnegative_int, default=0)
    parser.add_argument("--progress-every", type=nonnegative_int, default=50)
    parser.add_argument("--keep-vm", action="store_true")
    return parser.parse_args()


def require_success(response: dict[str, Any], context: str) -> dict[str, Any]:
    if not response.get("success", False):
        raise BenchmarkError(f"{context}: {response.get('message', 'unknown error')}")
    return response


def response_data(response: dict[str, Any]) -> dict[str, Any]:
    data = response.get("data")
    return data if isinstance(data, dict) else {}


def choose_cores(
    vm_cores: list[int],
    vcpus: int,
    target_vcpu: int,
    boot_core_arg: int | None,
    wake_core_arg: int | None,
) -> tuple[int, int]:
    if target_vcpu >= vcpus:
        raise BenchmarkError(f"TARGET_VCPU={target_vcpu} must be < VCPUS={vcpus}")
    if len(vm_cores) < min(vcpus, 2):
        raise BenchmarkError(f"Fluxion exposes too few VM cores for this run: {vm_cores}")

    boot_core = boot_core_arg if boot_core_arg is not None else vm_cores[0]
    if wake_core_arg is not None:
        wake_core = wake_core_arg
    elif target_vcpu == 0:
        wake_core = boot_core
    else:
        wake_core = vm_cores[min(target_vcpu, len(vm_cores) - 1)]

    missing = [core for core in (boot_core, wake_core) if core not in vm_cores]
    if missing:
        raise BenchmarkError(f"selected core(s) {missing} are not in Fluxion vm_cores={vm_cores}")
    if target_vcpu != 0 and boot_core == wake_core:
        raise BenchmarkError(
            f"boot_core and wake_core must differ when TARGET_VCPU={target_vcpu}"
        )
    return boot_core, wake_core


def wait_for_serial(
    client: FluxionClient,
    vm_id: int,
    needle: str,
    timeout_s: float,
    poll_s: float = 0.05,
) -> str:
    deadline = time.monotonic() + timeout_s
    last_output = ""
    while time.monotonic() < deadline:
        response = client.checked({"cmd": "serial_output", "vm_id": vm_id})
        output = str(response_data(response).get("output", ""))
        last_output = output
        if needle in output:
            return output
        time.sleep(poll_s)
    tail = last_output[-1000:]
    raise BenchmarkError(f"timed out waiting for serial marker {needle!r}; tail={tail!r}")


def schedule_initial_vcpu(
    client: FluxionClient,
    vm_id: int,
    vcpu_id: int,
    core_id: int,
) -> None:
    response = client.send(
        {"cmd": "schedule", "vm_id": vm_id, "vcpu_id": vcpu_id, "core_id": core_id}
    )
    if response.get("success", False):
        return

    message = str(response.get("message", "unknown error"))
    if "from state Active(" in message or "from state Activating(" in message:
        return
    raise BenchmarkError(f"initial schedule failed: {message}")


def write_selected_env(path: Path, values: dict[str, Any]) -> None:
    with path.open("w", encoding="utf-8") as handle:
        for key, value in values.items():
            handle.write(f"{key}={value}\n")


def record_sample(
    writer: csv.DictWriter[str],
    backend: str,
    workload: str,
    phase: str,
    operation: str,
    iteration: int,
    from_vcpus: int,
    to_vcpus: int,
    status: str,
    api_ns: int | None,
    dataplane_ns: int | None,
    detail: str,
) -> None:
    writer.writerow(
        {
            "backend": backend,
            "workload": workload,
            "phase": phase,
            "operation": operation,
            "iteration": iteration,
            "from_vcpus": from_vcpus,
            "to_vcpus": to_vcpus,
            "status": status,
            "api_ns": "" if api_ns is None else api_ns,
            "guest_visible_ns": "",
            "total_ns": "" if dataplane_ns is None else dataplane_ns,
            "dataplane_ns": "" if dataplane_ns is None else dataplane_ns,
            "detail": detail,
        }
    )


def measured_command(
    client: FluxionClient,
    cmd: dict[str, Any],
) -> tuple[dict[str, Any], int]:
    start = time.perf_counter_ns()
    response = client.send(cmd)
    api_ns = time.perf_counter_ns() - start
    return response, api_ns


def run() -> int:
    args = parse_args()
    if args.workload == "non-yielding" and (args.vcpus != 1 or args.target_vcpu != 0):
        raise BenchmarkError("non-yielding requires VCPUS=1 TARGET_VCPU=0")
    guest_example, ready_marker = WORKLOADS[args.workload]
    if not args.probe.exists():
        raise BenchmarkError(f"probe ELF does not exist: {args.probe}")
    if args.spinning_vcpus > args.vcpus:
        raise BenchmarkError(
            f"SPINNING_VCPUS={args.spinning_vcpus} must be <= VCPUS={args.vcpus}"
        )

    args.out_root.mkdir(parents=True, exist_ok=True)
    samples_path = args.out_root / "samples.csv"

    client = FluxionClient(args.socket, args.timeout_seconds)
    vm_id: int | None = None
    try:
        info = client.checked({"cmd": "info"})
        vm_cores_raw = response_data(info).get("vm_cores", [])
        vm_cores = [int(core) for core in vm_cores_raw]
        boot_core, wake_core = choose_cores(
            vm_cores, args.vcpus, args.target_vcpu, args.boot_core, args.wake_core
        )

        create = client.checked(
            {
                "cmd": "create",
                "max_cores": args.vcpus,
                "memory_mb": args.memory_mb,
                "priority": "best_effort",
                "guaranteed_cores": 0,
                "spinning_vcpus": args.spinning_vcpus,
                "net": None,
            }
        )
        vm_id = int(response_data(create)["vm_id"])

        client.checked(
            {
                "cmd": "boot",
                "vm_id": vm_id,
                "elf_path": str(args.probe),
                "attached_dirs": [],
                "args": [],
                "env": [],
            }
        )

        try:
            wait_for_serial(client, vm_id, ready_marker, args.timeout_seconds)
        except BenchmarkError:
            schedule_initial_vcpu(client, vm_id, 0, boot_core)
            wait_for_serial(client, vm_id, ready_marker, args.timeout_seconds)

        if args.target_vcpu != 0:
            schedule_initial_vcpu(client, vm_id, args.target_vcpu, wake_core)

        write_selected_env(
            args.out_root / "selected.env",
            {
                "vm_id": vm_id,
                "workload": args.workload,
                "guest_example": guest_example,
                "guest_elf_sha256": hashlib.sha256(args.probe.read_bytes()).hexdigest(),
                "ready_marker": ready_marker,
                "measurement_contract": "host-schedule-deschedule-v1",
                "boot_core": boot_core,
                "wake_core": wake_core,
                "vm_cores": ",".join(str(core) for core in vm_cores),
            },
        )

        fieldnames = [
            "backend",
            "workload",
            "phase",
            "operation",
            "iteration",
            "from_vcpus",
            "to_vcpus",
            "status",
            "api_ns",
            "guest_visible_ns",
            "total_ns",
            "dataplane_ns",
            "detail",
        ]
        with samples_path.open("w", newline="", encoding="utf-8") as handle:
            writer: csv.DictWriter[str] = csv.DictWriter(handle, fieldnames=fieldnames)
            writer.writeheader()

            total_iterations = args.warmup_iterations + args.iterations
            for iteration in range(1, total_iterations + 1):
                phase = "warmup" if iteration <= args.warmup_iterations else "measure"

                response, cycle_api_ns = measured_command(
                    client,
                    {
                        "cmd": "core_alloc_cycle",
                        "vm_id": vm_id,
                        "vcpu_id": args.target_vcpu,
                        "core_id": wake_core,
                    },
                )
                data = response_data(response)
                if not response.get("success", False):
                    record_sample(
                        writer,
                        args.backend,
                        args.workload,
                        phase,
                        "cycle",
                        iteration,
                        1,
                        1,
                        "error",
                        cycle_api_ns,
                        None,
                        str(response.get("message", "unknown error")),
                    )
                    raise BenchmarkError(str(response.get("message", "core_alloc_cycle failed")))

                deschedule_ns = data.get("deschedule_ns")
                schedule_ns = data.get("schedule_ns")
                for name, value in (("deschedule_ns", deschedule_ns), ("schedule_ns", schedule_ns)):
                    if type(value) is not int or value < 0:
                        raise BenchmarkError(f"core_alloc_cycle returned invalid {name}: {value!r}")
                detail_common = {
                    "cycle_api_ns": cycle_api_ns,
                    "core_id": wake_core,
                    "response": data,
                }
                record_sample(
                    writer,
                    args.backend,
                    args.workload,
                    phase,
                    "remove",
                    iteration,
                    1,
                    0,
                    "ok",
                    None,
                    deschedule_ns,
                    json.dumps(
                        {**detail_common, "hyperflux_operation": "deschedule"},
                        separators=(",", ":"),
                    ),
                )
                record_sample(
                    writer,
                    args.backend,
                    args.workload,
                    phase,
                    "add",
                    iteration,
                    0,
                    1,
                    "ok",
                    None,
                    schedule_ns,
                    json.dumps(
                        {**detail_common, "hyperflux_operation": "schedule"},
                        separators=(",", ":"),
                    ),
                )

                handle.flush()
                if (
                    args.progress_every > 0
                    and (iteration == 1 or iteration == total_iterations or iteration % args.progress_every == 0)
                ):
                    print(
                        f"[core-realloc][hyperflux] {phase} iteration "
                        f"{iteration}/{total_iterations}: ok",
                        file=sys.stderr,
                    )
                if args.settle_us:
                    time.sleep(args.settle_us / 1_000_000)

    finally:
        if vm_id is not None and not args.keep_vm:
            try:
                client.send({"cmd": "destroy", "vm_id": vm_id})
            except Exception as exc:  # noqa: BLE001 - cleanup must not mask primary errors.
                print(f"[core-realloc][hyperflux] warning: destroy VM {vm_id} failed: {exc}", file=sys.stderr)
        client.close()

    print(f"[core-realloc][hyperflux] samples: {samples_path}", file=sys.stderr)
    return 0


def main() -> int:
    try:
        return run()
    except BenchmarkError as exc:
        print(f"[core-realloc][hyperflux] ERROR: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
