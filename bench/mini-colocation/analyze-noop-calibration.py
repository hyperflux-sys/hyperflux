#!/usr/bin/env python3
"""Deprecated noop-calibration analyzer.

RX-ready server timing replaced same-path noop residual analysis. Keep this
stub so old automation fails closed with an explicit migration message.
"""

from __future__ import annotations

import sys


def main() -> int:
    print(
        "analyze-noop-calibration.py is deprecated; use "
        "server_rx_ready_to_reply_start_* fields from memcached summary.json "
        "instead.",
        file=sys.stderr,
    )
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
