#!/usr/bin/env bash
# Shared CPU affinity helpers for benchmark harnesses.

if [[ -n "${BENCH_LIB_CPU_AFFINITY_SH:-}" ]]; then
  # shellcheck disable=SC2317
  return 0 2>/dev/null || exit 0
fi
BENCH_LIB_CPU_AFFINITY_SH=1

BENCH_CPU_SYSFS="${BENCH_CPU_SYSFS:-/sys/devices/system/cpu}"

# Load generators belong on housekeeping CPUs. The scheduler does not balance
# threads across isolated CPUs (isolcpus), so a client that lands there can run
# all its threads on one of them. The kernel also refuses to steer receive work
# to isolated and to tickless CPUs (nohz_full).

# bench_cpu_file NAME: a CPU list the kernel reports, empty if it has none.
bench_cpu_file() {
  local list=""
  read -r list 2>/dev/null <"${BENCH_CPU_SYSFS}/$1" || true
  [[ "${list}" =~ ^[0-9,-]+$ ]] || list=""   # nohz_full reads "(null)" when unset
  printf '%s\n' "${list}"
}

# bench_cpu_lists minus|common A B: CPUs of list A not in B, or in both.
bench_cpu_lists() {
  python3 - "$@" <<'PY'
import sys


def expand(raw):
    cpus = set()
    for part in filter(None, (p.strip() for p in raw.split(","))):
        lo, _, hi = part.partition("-")
        cpus.update(range(int(lo), int(hi or lo) + 1))
    return cpus


a, b = expand(sys.argv[2]), expand(sys.argv[3])
out = []
for cpu in sorted(a - b if sys.argv[1] == "minus" else a & b):
    if out and out[-1][1] == cpu - 1:
        out[-1][1] = cpu
    else:
        out.append([cpu, cpu])
print(",".join(str(lo) if lo == hi else f"{lo}-{hi}" for lo, hi in out))
PY
}

bench_housekeeping_cpus() {
  local online
  online="$(bench_cpu_file online)"
  bench_cpu_lists minus "${online:-0}" "$(bench_cpu_file isolated),$(bench_cpu_file nohz_full)"
}

# bench_client_cpus_outside VAR LIST: housekeeping CPUs that are not in LIST,
# the default for a load generator. Empty if LIST covers the machine. Fails if
# only isolated or tickless CPUs are left, and asks for VAR.
bench_client_cpus_outside() {
  local cpus online
  cpus="$(bench_cpu_lists minus "$(bench_housekeeping_cpus)" "$2")"
  if [[ -z "${cpus}" ]]; then
    online="$(bench_cpu_file online)"
    if [[ -n "$(bench_cpu_lists minus "${online:-0}" "$2")" ]]; then
      printf '[bench] ERROR: every CPU outside %s is isolated or tickless, so none is left for the load generator; set %s\n' "$2" "$1" >&2
      return 1
    fi
  fi
  printf '%s\n' "${cpus}"
}

# bench_require_client_cpus VAR LIST: fail if LIST has isolated CPUs. A client
# host of a two-host testbed has its own CPUs, which this host cannot check.
bench_require_client_cpus() {
  local isolated
  [[ "${HF_TESTBED:-same-host}" == same-host ]] || return 0
  isolated="$(bench_cpu_lists common "$2" "$(bench_cpu_file isolated)")"
  [[ -n "${isolated}" ]] || return 0
  printf '[bench] ERROR: %s=%s includes isolated CPUs %s, where the kernel does not balance threads; use housekeeping CPUs such as %s\n' \
    "$1" "$2" "${isolated}" "$(bench_housekeeping_cpus)" >&2
  return 1
}

bench_default_driver_cores_for_app_cores() {
  local app_cores="$1"
  python3 - "$(bench_housekeeping_cpus)" "${app_cores}" "${BENCH_CPU_SYSFS}" <<'PY'
import pathlib
import sys

sysfs = pathlib.Path(sys.argv[3])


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
    cpu_path = sysfs / f"cpu{cpu}"
    nodes = set()
    try:
        for child in cpu_path.iterdir():
            if child.name.startswith("node") and child.name[4:].isdigit():
                nodes.add(int(child.name[4:]))
    except OSError:
        pass
    return nodes


def thread_siblings(cpu):
    sibling_path = sysfs / f"cpu{cpu}/topology/thread_siblings_list"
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
      *)
        bench_require_client_cpus "${var_name}" "${override}" || return 1
        printf '%s\n' "${override}"
        ;;
    esac
    return
  fi
  if [[ -n "${app_cores}" && "${HF_TESTBED:-same-host}" == same-host ]]; then
    bench_client_cpus_outside "${var_name}" "${app_cores}" >/dev/null || return 1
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
