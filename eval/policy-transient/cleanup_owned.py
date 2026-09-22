#!/usr/bin/env python3
"""Recover parked threads from one identified, terminated experiment daemon.

Uses the existing kFlux ABORT_PARK teardown ioctl, never an allocation command.
PID, process group, and kernel start time must all match the captured identity.
"""
import argparse
import errno
import fcntl
import json
import os
from pathlib import Path
import signal
import time

PROC = Path('/proc')


def identity(pid, proc=PROC):
    try:
        path = proc/str(pid)
        text = (path/'stat').read_text()
        fields = text[text.rfind(')')+2:].split()
        return dict(pid=int(pid), pgid=int(fields[2]), start_ticks=int(fields[19]),
                    state=fields[0], comm=(path/'comm').read_text().strip())
    except (OSError, ValueError, IndexError):
        return None


def matches(actual, expected):
    return actual is not None and actual.get('comm') == 'fluxion' and all(
        actual.get(key) == expected.get(key) for key in ['pid', 'pgid', 'start_ticks'])


def owned_daemons(pgid, proc=PROC):
    out = []
    for path in proc.glob('[0-9]*'):
        item = identity(int(path.name), proc)
        if item and item['pgid'] == pgid and item['comm'] == 'fluxion':
            out.append(item)
    return out


def recover(expected):
    pid = expected['pid']
    report = dict(identity=expected, aborted_tids=[], outcome='already_gone')
    if identity(pid) is None:
        return report
    if not matches(identity(pid), expected):
        raise ValueError('daemon identity changed; refusing recovery')
    # Pin the process identity for signals even if its numeric PID is reused.
    try:
        pidfd = os.pidfd_open(pid)
    except ProcessLookupError:
        return report
    try:
        current = identity(pid)
        if current is None:
            return report
        if not matches(current, expected):
            raise ValueError('daemon identity changed while opening pidfd')
        if current['state'] != 'Z':
            signal.pidfd_send_signal(pidfd, signal.SIGTERM)
            deadline = time.monotonic()+3
            while time.monotonic() < deadline:
                current = identity(pid)
                if current is None or current['state'] == 'Z':
                    break
                time.sleep(.05)
            current = identity(pid)
            if matches(current, expected) and current['state'] != 'Z':
                signal.pidfd_send_signal(pidfd, signal.SIGKILL)
                time.sleep(.1)
        current = identity(pid)
        if current is None:
            return report
        if not matches(current, expected) or current['state'] != 'Z':
            raise ValueError('daemon has not terminated; refusing parked-thread recovery')
        fd = os.open('/dev/kflux', os.O_RDWR)
        try:
            if fcntl.ioctl(fd, (0xF1 << 8) | 4, 0) != 7:
                raise ValueError('unexpected kFlux API version')
            for task in (PROC/str(pid)/'task').iterdir():
                try:
                    status = (task/'status').read_text()
                    parked = (task/'wchan').read_text().strip() == 'kflux_park'
                except FileNotFoundError:
                    continue
                if not parked:
                    continue
                if f'Tgid:\t{pid}\n' not in status or not matches(identity(pid), expected):
                    raise ValueError('thread ownership changed; refusing abort')
                tid = int(task.name)
                try:
                    fcntl.ioctl(fd, (0xF1 << 8) | 6, tid)
                    report['aborted_tids'].append(tid)
                except OSError as error:
                    if error.errno not in (errno.ESRCH, errno.EALREADY):
                        raise
        finally:
            os.close(fd)
        deadline = time.monotonic()+5
        while identity(pid) is not None and time.monotonic() < deadline:
            time.sleep(.05)
        report['outcome'] = 'recovered' if identity(pid) is None else 'process_remains'
        return report
    finally:
        os.close(pidfd)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ['pid', 'pgid', 'start-ticks']:
        parser.add_argument('--'+name, type=int, required=True)
    args = parser.parse_args()
    expected = dict(pid=args.pid, pgid=args.pgid, start_ticks=args.start_ticks)
    report = recover(expected)
    print(json.dumps(report))
    return int(report['outcome'] == 'process_remains')


if __name__ == '__main__':
    raise SystemExit(main())
