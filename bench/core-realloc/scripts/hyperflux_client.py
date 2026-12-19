"""Shared JSON socket transport and boot readiness for HyperFlux benchmarks."""
from __future__ import annotations

import argparse
import hashlib
import os
import struct
import json
import socket
import subprocess
import time
from pathlib import Path
from typing import Any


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

    def peer_identity(self) -> dict[str, Any]:
        """Identify the executable actually serving this Linux Unix socket."""
        pid, uid, gid = struct.unpack("3i", self.sock.getsockopt(
            socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize("3i")))
        executable = Path(f"/proc/{pid}/exe")
        try:
            with executable.open("rb") as handle:
                hasher = hashlib.sha256()
                for chunk in iter(lambda: handle.read(1024 * 1024), b""):
                    hasher.update(chunk)
                digest = hasher.hexdigest()
            path = os.readlink(executable)
        except PermissionError:
            # The launchers start the daemon with sudo; a root process's exe
            # link is unreadable to the client, so read it the same way.
            try:
                path = subprocess.run(["sudo", "-n", "readlink", str(executable)], check=True,
                                      capture_output=True, text=True).stdout.strip()
                digest = subprocess.run(["sudo", "-n", "sha256sum", str(executable)], check=True,
                                        capture_output=True, text=True).stdout.split()[0]
            except (OSError, subprocess.CalledProcessError, IndexError) as error:
                raise BenchmarkError(f"cannot identify daemon pid {pid}: {error}") from error
        return {"pid": pid, "uid": uid, "gid": gid,
                "executable": path, "executable_sha256": digest}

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


def response_data(response: dict[str, Any]) -> dict[str, Any]:
    data = response.get("data")
    return data if isinstance(data, dict) else {}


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
        response = client.checked({"cmd": "serial_output", "vm": {"id": vm_id}})
        output = str(response_data(response).get("output", ""))
        last_output = output
        if needle in output:
            return output
        time.sleep(poll_s)
    tail = last_output[-1000:]
    raise BenchmarkError(f"timed out waiting for serial marker {needle!r}; tail={tail!r}")
