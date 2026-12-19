"""Apply a two-host run's client-to-server TSC map (eval/common/testbeds).

Two-host load generators record some outputs in the client's TSC domain:
the colocation runner's driver-private files (memcached/, tpch-lc/, x264/)
and anything else a client tool leaves unmapped. The run's evidence file
(`raw/client-clock.json` from the colocation runner, `peer-clock.json` from
the resource-efficiency peer) holds the map. This module applies it with the
same integer arithmetic as `hf_tsc_sync::ClockMap::to_server`, so a value
mapped here equals the one the client tool would have written.
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Callable


def map_from_report(report: dict) -> Callable[[int], int]:
    """Return client TSC -> server TSC for a clock report."""
    before = report['map']['before']
    after = report['map']['after']
    c0, s0 = int(before['client_tsc']), int(before['server_tsc'])
    ds = int(after['server_tsc']) - s0
    span = int(after['client_tsc']) - c0
    if span <= 0 or ds <= 0:
        raise ValueError('client clock map probes are not increasing')

    def to_server(client_tsc: int) -> int:
        product = (int(client_tsc) - c0) * ds
        # Rust i128 division truncates toward zero.
        step = abs(product) // span
        return max(0, s0 + (step if product >= 0 else -step))

    return to_server


def snapshot_map(snapshot_dir: Path) -> Callable[[int], int] | None:
    """The map of a colocation snapshot, or None for a same-host run."""
    path = Path(snapshot_dir) / 'raw' / 'client-clock.json'
    if not path.is_file():
        return None
    return map_from_report(json.loads(path.read_text()))


if __name__ == '__main__':
    # Matches hf_tsc_sync's map_applies_offset_and_rate test.
    f = map_from_report({'map': {
        'before': {'client_tsc': 10_000_000, 'server_tsc': 11_000_000},
        'after': {'client_tsc': 1_010_000_000, 'server_tsc': 1_011_100_000}}})
    assert f(10_000_000) == 11_000_000
    assert f(510_000_000) == 511_050_000
    assert f(0) == 999_000
    print('ok')
