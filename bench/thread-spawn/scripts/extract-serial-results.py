#!/usr/bin/env python3
"""Extract base64 tar.gz benchmark results emitted by a VM serial console."""

from __future__ import annotations

import base64
import io
import sys
import tarfile
from pathlib import Path


BEGIN = "HF_THREAD_SPAWN_RESULTS_BEGIN"
END = "HF_THREAD_SPAWN_RESULTS_END"


def main() -> int:
    if len(sys.argv) != 3:
        print("usage: extract-serial-results.py SERIAL_LOG OUTPUT_DIR", file=sys.stderr)
        return 2

    serial_path = Path(sys.argv[1])
    output_dir = Path(sys.argv[2])
    text = serial_path.read_text(errors="replace")

    start = text.find(BEGIN)
    end = text.find(END)
    if start < 0 or end < 0 or end <= start:
        print(f"[thread-spawn][error] result markers not found in {serial_path}", file=sys.stderr)
        return 1

    payload_text = text[start + len(BEGIN) : end]
    payload = "".join(payload_text.split())
    try:
        data = base64.b64decode(payload, validate=True)
    except Exception as err:
        print(f"[thread-spawn][error] invalid base64 payload in {serial_path}: {err}", file=sys.stderr)
        return 1

    output_dir.mkdir(parents=True, exist_ok=True)
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as archive:
        for member in archive.getmembers():
            target = (output_dir / member.name).resolve()
            if not str(target).startswith(str(output_dir.resolve())):
                print(f"[thread-spawn][error] unsafe path in serial payload: {member.name}", file=sys.stderr)
                return 1
        archive.extractall(output_dir)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
