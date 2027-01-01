#!/usr/bin/env python3
"""Measure what reading files costs in a VM and where the time goes; see README.md."""

import argparse
import collections
import os
import pathlib
import statistics
import subprocess
import sys
import tempfile
import time

REPO = pathlib.Path(__file__).resolve().parents[2]
HYPERFLUX = REPO / "hyperflux"
EXAMPLES = HYPERFLUX / "target/release/examples"
GUEST = REPO / "bench/file-read/guest"
LINUX_PROGRAM = GUEST / "target/x86_64-unknown-linux-gnu/release/file-read"
VM_PROGRAM = GUEST / "target/x86_64-unknown-fluxos/release/file-read"
# Size in bytes and number of files.
FILES = {0: 500, 1 << 10: 1000, 4 << 10: 1000, 16 << 10: 1000}
FILES |= {64 << 10: 500, 256 << 10: 200, 1 << 20: 100}


def tree_case(text):
    cpus, threads = text.split(":")
    return int(cpus), int(threads)


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--cores", required=True, help="idle cores of one NUMA node, for example 2,4,6,8"
    )
    parser.add_argument("--tree", type=pathlib.Path, help="also read all files in this directory")
    parser.add_argument(
        "--tree-cases",
        type=tree_case,
        nargs="+",
        metavar="CPUS:THREADS",
        help="how to read the tree (default: 1:1 and all cores with one thread each)",
    )
    parser.add_argument(
        "--cold", action="store_true", help="read the tree from the disk, not the page cache"
    )
    parser.add_argument("--rounds", type=int, default=10, help="reads of each file in one run")
    parser.add_argument("--reps", type=int, default=3)
    parser.add_argument("--out", type=pathlib.Path, help="the files to read are made here too")
    parser.add_argument("--skip-build", action="store_true")
    args = parser.parse_args()
    args.cores = args.cores.split(",")
    args.tree_cases = args.tree_cases or [(1, 1), (len(args.cores), len(args.cores))]
    if max(cpus for cpus, _ in args.tree_cases) > len(args.cores):
        parser.error("--tree-cases needs more CPUs than --cores has")
    return args


def build():
    def cargo(folder, *args):
        subprocess.run(["cargo", "build", "--locked", "--release", *args], cwd=folder, check=True)

    subprocess.run([HYPERFLUX / "fluxos-std/build.sh"], check=True)
    cargo(GUEST)
    cargo(GUEST, "--target", "x86_64-unknown-linux-gnu")
    examples = ("--example", "bench_elf_runner", "--example", "attached_dir_steps")
    cargo(HYPERFLUX, "-p", "hyperflux-vmm", *examples)


def make_files(folder):
    for size, count in FILES.items():
        (folder / str(size)).mkdir()
        for number in range(count):
            (folder / str(size) / f"{number:04}").write_bytes(os.urandom(size))


def drop_from_page_cache(tree):
    for folder, _, names in os.walk(tree):
        for name in names:
            path = os.path.join(folder, name)
            if os.path.isfile(path) and not os.path.islink(path):
                file = os.open(path, os.O_RDONLY)
                os.posix_fadvise(file, 0, 0, os.POSIX_FADV_DONTNEED)
                os.close(file)


class Runner:
    def __init__(self, log):
        self.log = log

    def run(self, cores, command, env=None):
        """The lines of numbers that a program prints."""
        command = ["taskset", "-c", ",".join(cores), *map(str, command)]
        print("+", *command, file=self.log, flush=True)
        result = subprocess.run(
            command,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            errors="replace",
            env=os.environ | (env or {}),
        )
        print(result.stdout, file=self.log, flush=True)
        lines = [line.split() for line in result.stdout.splitlines()]
        rows = [line for line in lines if line and line[0] in ("step", "tree")]
        if result.returncode or not rows:
            sys.exit(f"{command} failed:\n{result.stdout}")
        return rows

    def linux(self, cores, variable, directory, env):
        return self.run(cores, [LINUX_PROGRAM], {variable: str(directory), **env})

    def host(self, cores, files, rounds):
        return self.run(cores, [EXAMPLES / "attached_dir_steps", files, rounds])

    def vm(self, cores, variable, directory, env):
        # Nobody would wake a vCPU that stops here, so they all keep polling.
        vcpus = len(cores)
        command = [EXAMPLES / "bench_elf_runner", "--cores", ",".join(cores)]
        command += ["--vcpus", vcpus, "--spinning-vcpus", vcpus, "--memory-mb", 1024]
        command += ["--attach-dir", f"files={directory}"]
        for name, value in {variable: "/files", **env}.items():
            command += ["--env", f"{name}={value}"]
        return self.run(cores, [*command, VM_PROGRAM])


def measure_steps(runner, args, files):
    times = collections.defaultdict(list)
    env = {"ROUNDS": str(args.rounds)}
    core = args.cores[:1]
    for _ in range(args.reps):
        for level, rows in (
            ("linux", runner.linux(core, "FILES", files, env)),
            ("host", runner.host(core, files, args.rounds)),
            ("vm", runner.vm(core, "FILES", files, env)),
        ):
            for _, step, size, median, _ in rows:
                times[int(size), step, level].append(int(median))
    yield "size\tstep\tlinux_ns\thost_ns\tvm_ns"
    for size, step in dict.fromkeys((size, step) for size, step, _ in times):
        cells = (times.get((size, step, level)) for level in ("linux", "host", "vm"))
        values = (f"{statistics.median(cell):.0f}" if cell else "-" for cell in cells)
        yield "\t".join([str(size), step, *values])


def measure_tree(runner, args):
    yield "system\tcpus\tthreads\tfiles\tbytes\tlist_ms\tread_ms"
    for cpus, threads in args.tree_cases:
        for system in (runner.linux, runner.vm):
            runs = []
            for _ in range(args.reps):
                if args.cold:
                    drop_from_page_cache(args.tree)
                # If the files may be in the page cache, the first round puts them there.
                env = {"THREADS": str(threads), "ROUNDS": "1" if args.cold else "3"}
                rows = system(args.cores[:cpus], "TREE", args.tree.resolve(), env)
                runs.append([int(number) for number in rows[-1][1:]])
            _, files, size, *_ = runs[-1]
            listed, read = (statistics.median(run[i] for run in runs) / 1000 for i in (3, 4))
            yield (
                f"{system.__name__}\t{cpus}\t{threads}\t{files}\t{size}\t{listed:.0f}\t{read:.0f}"
            )


def main():
    args = parse_args()
    out = args.out or REPO / "results/file-read" / time.strftime("%Y%m%d-%H%M%S")
    out.mkdir(parents=True, exist_ok=True)
    if not args.skip_build:
        build()

    def write(name, lines):
        with open(out / name, "w") as file:
            for line in lines:
                print(line, file=file, flush=True)
                print(line)

    with (
        open(out / "runs.log", "w") as log,
        tempfile.TemporaryDirectory(prefix="files-", dir=out) as files,
    ):
        runner = Runner(log)
        make_files(pathlib.Path(files))
        write("steps.tsv", measure_steps(runner, args, files))
        if args.tree:
            print()
            write("tree.tsv", measure_tree(runner, args))
    print(f"\nWritten to {out}", file=sys.stderr)


if __name__ == "__main__":
    main()
