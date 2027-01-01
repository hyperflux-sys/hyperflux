#!/usr/bin/env python3
"""Measure what the time slices of a VM cost on this machine; see README.md."""

import argparse
import json
import pathlib
import random
import re
import statistics
import subprocess
import sys
import tempfile
import time

REPO = pathlib.Path(__file__).resolve().parents[2]
HYPERFLUX = REPO / "hyperflux"
FLUXION = HYPERFLUX / "target/release/fluxion"
HF_CTL = HYPERFLUX / "target/release/hf-ctl"
PROBE = (
    HYPERFLUX
    / "hyperflux-guest-apps/target/x86_64-unknown-none/release/examples/time_slice_probe"
)
VM = "time-slice"


def numbers(text):
    return [int(number) for number in text.split(",")]


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--cores",
        required=True,
        help="three idle cores, for example 2,4,6: Fluxion uses two, the VM one",
    )
    parser.add_argument(
        "--slices", type=numbers, default=[20, 50, 100, 300, 1000, 3000], help="microseconds"
    )
    parser.add_argument(
        "--working-sets", type=numbers, default=[4, 512, 16384], help="KiB per thread"
    )
    parser.add_argument("--reps", type=int, default=5)
    parser.add_argument("--milliseconds", type=int, default=1500, help="length of one run")
    parser.add_argument("--out", type=pathlib.Path)
    parser.add_argument("--skip-build", action="store_true")
    return parser.parse_args()


class Daemon:
    def __init__(self, cores, log):
        self.folder = tempfile.TemporaryDirectory(prefix="hf-time-slice-")
        self.socket = f"{self.folder.name}/fluxion.sock"
        self.process = subprocess.Popen(
            [FLUXION, "--socket", self.socket, "--allowed-cores", cores]
            + ["--actuation-backend", "affinity"],
            stdout=log,
            stderr=subprocess.STDOUT,
        )

    def __enter__(self):
        for _ in range(100):
            if self.process.poll() is not None:
                break
            if self.ctl("info", check=False).returncode == 0:
                return self
            time.sleep(0.1)
        self.__exit__()
        sys.exit("Fluxion did not start; its messages are in fluxion.log")

    def __exit__(self, *_):
        self.process.terminate()
        self.process.wait()
        self.folder.cleanup()

    def ctl(self, *args, check=True):
        command = [HF_CTL, "--socket", self.socket, *map(str, args)]
        return subprocess.run(command, capture_output=True, text=True, check=check)

    def interrupts(self):
        """How many interrupts the VM has got."""
        output = self.ctl("list").stdout
        vms = json.loads(output[output.index("[") :])
        return sum(vcpu["injected_interrupts"] for vcpu in vms[0]["forced_preemption"])

    def run(self, time_slice, working_set, milliseconds):
        self.ctl(
            *("run", "--name", VM, "--max-cores", 1, "--memory", 128, "--elf", PROBE),
            *("--time-slice-us", time_slice),
            *("--env", f"MILLISECONDS={milliseconds}", "--env", f"WORKING_SET_KB={working_set}"),
        )
        try:
            deadline = time.monotonic() + milliseconds / 1000 + 30
            serial = ""
            while "time_slice_probe: ok" not in serial:
                if time.monotonic() > deadline:
                    sys.exit(f"The VM did not finish. Its output:\n{serial}")
                time.sleep(0.1)
                serial = self.ctl("serial-output", "--name", VM).stdout
            threads = re.findall(r"steps=(\d+) turns=\d+ longest_pause_ns=(\d+)", serial)
            return {
                "slice_us": time_slice,
                "working_set_kb": working_set,
                "steps": sum(int(steps) for steps, _ in threads),
                "longest_pause_us": max(int(pause) for _, pause in threads) / 1000,
                "interrupts": self.interrupts(),
            }
        finally:
            self.ctl("destroy", "--name", VM, check=False)


def summary(runs, milliseconds):
    def median(time_slice, working_set, field):
        return statistics.median(
            run[field]
            for run in runs
            if (run["slice_us"], run["working_set_kb"]) == (time_slice, working_set)
        )

    yield "slice_us\tworking_set_kb\tinterrupts_per_s\tlost_percent\tus_per_interrupt\tlongest_pause_us"
    for time_slice, working_set in sorted(
        {(run["slice_us"], run["working_set_kb"]) for run in runs if run["slice_us"]}
    ):
        lost = 1 - median(time_slice, working_set, "steps") / median(0, working_set, "steps")
        interrupts = median(time_slice, working_set, "interrupts")
        each = f"{lost * milliseconds * 1000 / interrupts:.1f}" if interrupts else "-"
        pause = median(time_slice, working_set, "longest_pause_us")
        yield (
            f"{time_slice}\t{working_set}\t{interrupts * 1000 / milliseconds:.0f}"
            f"\t{lost * 100:.1f}\t{each}\t{pause:.0f}"
        )


def main():
    args = parse_args()
    out = args.out or REPO / "results/time-slice" / time.strftime("%Y%m%d-%H%M%S")
    out.mkdir(parents=True, exist_ok=True)
    if not args.skip_build:
        # This also builds the guest.
        command = ["cargo", "build", "--locked", "--release", "-p", "fluxion", "-p", "hf-ctl"]
        subprocess.run(command, cwd=HYPERFLUX, check=True)

    # The order is random, so that a machine that gets slower does not favor one case.
    cases = [(s, w) for s in [0, *args.slices] for w in args.working_sets] * args.reps
    random.shuffle(cases)
    runs = []
    with (
        open(out / "fluxion.log", "w") as log,
        open(out / "runs.jsonl", "w") as raw,
        Daemon(args.cores, log) as daemon,
    ):
        for number, (time_slice, working_set) in enumerate(cases, 1):
            print(f"\r{number}/{len(cases)}", end="", file=sys.stderr, flush=True)
            runs.append(daemon.run(time_slice, working_set, args.milliseconds))
            print(json.dumps(runs[-1]), file=raw, flush=True)
    print(file=sys.stderr)
    table = "\n".join(summary(runs, args.milliseconds))
    (out / "summary.tsv").write_text(table + "\n")
    print(table)
    print(f"\nWritten to {out}", file=sys.stderr)


if __name__ == "__main__":
    main()
