#!/usr/bin/env python3
"""Summarize optional runtime-transfer telemetry, retaining incomplete attempts."""

import argparse
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
from runtime_transfer_analysis import summarize


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("telemetry", type=Path)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    rows = []
    malformed = 0
    for line in args.telemetry.open():
        try:
            row = json.loads(line)
            if isinstance(row, dict):
                rows.append(row)
            else:
                malformed += 1
        except json.JSONDecodeError:
            malformed += 1
    result = summarize(rows)
    result["malformed_lines"] = malformed
    if malformed:
        result["complete"] = False
    output = json.dumps(result, indent=2) + "\n"
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(output)
    else:
        print(output, end="")


if __name__ == "__main__":
    main()
