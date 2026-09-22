#!/usr/bin/env python3
"""Capture host state without changing preparation or experiment placement."""

import argparse
import json
from pathlib import Path
import subprocess

CPU_ROOT = Path("/sys/devices/system/cpu")


def read(path):
    try:
        return Path(path).read_text().strip()
    except OSError:
        return None


def capture(output):
    output.mkdir(parents=True, exist_ok=True)
    state = {
        "uname": subprocess.check_output(["uname", "-a"], text=True).strip(),
        "cmdline": read("/proc/cmdline"),
        "online": read(CPU_ROOT / "online"),
        "isolated": read(CPU_ROOT / "isolated"),
        "nohz_full": read(CPU_ROOT / "nohz_full"),
        "no_turbo": read(CPU_ROOT / "intel_pstate/no_turbo"),
        "cpus": {},
        "irqs": {},
        "kflux_loaded": Path("/sys/module/kflux").exists(),
    }
    cpus = sorted(
        (p for p in CPU_ROOT.glob("cpu[0-9]*") if p.name[3:].isdigit()),
        key=lambda p: int(p.name[3:]),
    )
    for cpu in cpus:
        fields = [
            "scaling_governor",
            "scaling_min_freq",
            "scaling_max_freq",
            "scaling_cur_freq",
        ]
        state["cpus"][cpu.name[3:]] = {
            key: read(cpu / "cpufreq" / key) for key in fields
        }
        state["cpus"][cpu.name[3:]]["siblings"] = read(
            cpu / "topology/thread_siblings_list"
        )
    for irq in Path("/proc/irq").glob("[0-9]*"):
        state["irqs"][irq.name] = {
            key: read(irq / key)
            for key in ["smp_affinity_list", "effective_affinity_list"]
        }
    (output / "machine.json").write_text(json.dumps(state, indent=2) + "\n")
    commands = {
        "topology.txt": ["lscpu", "-e=CPU,CORE,SOCKET,NODE,ONLINE"],
        "processes.txt": ["ps", "-eo", "pid,psr,pcpu,comm"],
        "modules.txt": ["lsmod"],
        "network.txt": ["ip", "-br", "addr"],
    }
    for name, command in commands.items():
        (output / name).write_text(subprocess.check_output(command, text=True))
    (output / "interrupts.txt").write_text(read("/proc/interrupts") or "")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    capture(parser.parse_args().output)


if __name__ == "__main__":
    main()
