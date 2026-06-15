#!/usr/bin/env python3
"""Run the HyperFlux VM memory-overhead matrix."""

from __future__ import annotations

import argparse
import csv
import json
import os
import sys
import time
from pathlib import Path


EXP_ROOT = Path(__file__).resolve().parents[1]
EVAL_ROOT = EXP_ROOT.parent
REPO_ROOT = EVAL_ROOT.parent
sys.path.insert(0, str(EVAL_ROOT))

from common import hello_matrix as matrix  # noqa: E402


def write_manifest(cfg: matrix.RunConfig, target_names: list[str], results: list[dict]) -> None:
    manifest = {
        "experiment": "mem-overhead",
        "repo_root": str(REPO_ROOT),
        "exp_root": str(EXP_ROOT),
        "common_root": str(matrix.EXP_ROOT),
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
        "host": matrix.host_facts(),
    }
    cfg.out_dir.mkdir(parents=True, exist_ok=True)
    (cfg.out_dir / "manifest.json").write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    with (cfg.out_dir / "summary.csv").open("w", newline="") as f:
        fieldnames = [
            "target",
            "status",
            "reason",
            "rss_kb_median",
            "pss_kb_median",
            "private_kb_median",
            "shared_kb_median",
            "configured_guest_memory_kb",
            "rss_minus_configured_guest_kb_median",
            "pss_minus_configured_guest_kb_median",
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
        for name, target in matrix.TARGETS.items():
            print(f"{name}\t{target.description}")
        return 0

    target_names = matrix.parse_targets(args.targets)
    cfg = matrix.RunConfig(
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

    matrix.build_common_assets()
    matrix.build_optional_assets(cfg, set(target_names))

    results = []
    for name in target_names:
        target = matrix.TARGETS[name]
        print(f"[mem-overhead] running {name}", flush=True)
        result = matrix.run_one(target, cfg)
        results.append(result)
        print(f"[mem-overhead] {name}: {result['status']}", flush=True)

    write_manifest(cfg, target_names, results)
    if cfg.require_all and any(result["status"] != "ok" for result in results):
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
