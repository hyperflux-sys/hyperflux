#!/usr/bin/env bash
# Shared CPU affinity helpers for benchmark harnesses.

if [[ -n "${BENCH_LIB_CPU_AFFINITY_SH:-}" ]]; then
  # shellcheck disable=SC2317
  return 0 2>/dev/null || exit 0
fi
BENCH_LIB_CPU_AFFINITY_SH=1

bench_default_driver_cores_for_app_cores() {
  local app_cores="$1"
  local online
  online="$(cat /sys/devices/system/cpu/online 2>/dev/null || echo "0")"
  python3 - "${online}" "${app_cores}" <<'PY'
import pathlib
import sys


def expand(raw):
    cpus = set()
    if not raw:
        return cpus
    for part in raw.split(","):
        part = part.strip()
        if not part:
            continue
        if "-" in part:
            lo, hi = part.split("-", 1)
            cpus.update(range(int(lo), int(hi) + 1))
        else:
            cpus.add(int(part))
    return cpus


def compress(cpus):
    items = sorted(cpus)
    if not items:
        return ""
    ranges = []
    start = prev = items[0]
    for cpu in items[1:]:
        if cpu == prev + 1:
            prev = cpu
            continue
        ranges.append((start, prev))
        start = prev = cpu
    ranges.append((start, prev))
    return ",".join(str(a) if a == b else f"{a}-{b}" for a, b in ranges)


def cpu_nodes(cpu):
    cpu_path = pathlib.Path(f"/sys/devices/system/cpu/cpu{cpu}")
    nodes = set()
    try:
        for child in cpu_path.iterdir():
            if child.name.startswith("node") and child.name[4:].isdigit():
                nodes.add(int(child.name[4:]))
    except OSError:
        pass
    return nodes


def thread_siblings(cpu):
    sibling_path = pathlib.Path(
        f"/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings_list"
    )
    try:
        return expand(sibling_path.read_text(encoding="utf-8").strip())
    except OSError:
        return set()


online = expand(sys.argv[1])
app = expand(sys.argv[2])
if not app:
    print("")
    raise SystemExit(0)

app_nodes = set()
for cpu in app:
    app_nodes.update(cpu_nodes(cpu))

same_node = set(online)
if app_nodes:
    same_node = {cpu for cpu in online if cpu_nodes(cpu) & app_nodes}

exclude = set(app)
for cpu in app:
    exclude.update(thread_siblings(cpu))

candidates = same_node - exclude
if not candidates:
    candidates = same_node - app
if not candidates:
    candidates = online - exclude
if not candidates:
    candidates = online - app

print(compress(candidates))
PY
}

bench_resolve_driver_cores() {
  local var_name="$1"
  local app_cores="$2"
  local override
  if [[ -v ${var_name} ]]; then
    override="${!var_name}"
    case "${override}" in
      disabled|none|off) printf '\n' ;;
      *) printf '%s\n' "${override}" ;;
    esac
    return
  fi
  bench_default_driver_cores_for_app_cores "${app_cores}"
}

bench_split_core_mask_by_physical_core() {
  local cores="$1"
  python3 - "${cores}" <<'PY'
import pathlib
import sys


def expand(raw):
    cpus = set()
    if not raw:
        return cpus
    for part in raw.split(","):
        part = part.strip()
        if not part:
            continue
        if "-" in part:
            lo, hi = part.split("-", 1)
            cpus.update(range(int(lo), int(hi) + 1))
        else:
            cpus.add(int(part))
    return cpus


def compress(cpus):
    items = sorted(cpus)
    if not items:
        return ""
    ranges = []
    start = prev = items[0]
    for cpu in items[1:]:
        if cpu == prev + 1:
            prev = cpu
            continue
        ranges.append((start, prev))
        start = prev = cpu
    ranges.append((start, prev))
    return ",".join(str(a) if a == b else f"{a}-{b}" for a, b in ranges)


def thread_siblings(cpu):
    sibling_path = pathlib.Path(
        f"/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings_list"
    )
    try:
        return expand(sibling_path.read_text(encoding="utf-8").strip())
    except OSError:
        return {cpu}


mask = expand(sys.argv[1])
groups = []
seen = set()
for cpu in sorted(mask):
    group = thread_siblings(cpu) & mask
    if not group:
        group = {cpu}
    key = tuple(sorted(group))
    if key in seen:
        continue
    seen.add(key)
    groups.append(group)

groups.sort(key=lambda group: min(group))
if len(groups) < 2:
    print(compress(mask))
    print("")
    raise SystemExit(0)

cut = (len(groups) + 1) // 2
left = set().union(*groups[:cut])
right = set().union(*groups[cut:])
print(compress(left))
print(compress(right))
PY
}

bench_core_masks_share_physical_core() {
  local left="$1"
  local right="$2"
  local result
  result="$(python3 - "${left}" "${right}" <<'PY'
import pathlib
import sys


def expand(raw):
    cpus = set()
    if not raw:
        return cpus
    for part in raw.split(","):
        part = part.strip()
        if not part:
            continue
        if "-" in part:
            lo, hi = part.split("-", 1)
            cpus.update(range(int(lo), int(hi) + 1))
        else:
            cpus.add(int(part))
    return cpus


def thread_siblings(cpu):
    sibling_path = pathlib.Path(
        f"/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings_list"
    )
    try:
        siblings = expand(sibling_path.read_text(encoding="utf-8").strip())
        return siblings or {cpu}
    except OSError:
        return {cpu}


left = expand(sys.argv[1])
right = expand(sys.argv[2])
expanded_left = set(left)
for cpu in left:
    expanded_left.update(thread_siblings(cpu))

print("1" if expanded_left & right else "0")
PY
)"
  [[ "${result}" == "1" ]]
}
