#!/usr/bin/env bash
set -euo pipefail

usage() {
  cat <<'EOF'
Usage:
  ./eval/run.sh <exp-name> <actuation-mode> [label] [-- command ...]
  ./eval/run.sh --help

Examples:
  ./eval/run.sh exp1 kflux pilot -- just vmm-test-no-run
  ./eval/run.sh exp2 static baseline

This scaffold does not implement experiment logic itself. It standardizes:
- results directory creation
- metadata capture
- command recording
- optional stdout/stderr capture when a command is supplied
EOF
}

if [[ "${1:-}" == "--help" || "${1:-}" == "-h" ]]; then
  usage
  exit 0
fi

if [[ $# -lt 2 ]]; then
  usage >&2
  exit 1
fi

exp_name="$1"
actuation_mode="$2"
shift 2

label=""
if [[ $# -gt 0 && "${1:-}" != "--" ]]; then
  label="$1"
  shift
fi

command=()
if [[ $# -gt 0 ]]; then
  if [[ "$1" != "--" ]]; then
    printf '[eval-run][error] unexpected argument: %s\n' "$1" >&2
    printf '[eval-run][error] use -- before the command to execute\n' >&2
    exit 1
  fi
  shift
  command=("$@")
fi

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
results_root="${repo_root}/results"
date_utc="$(date -u +%Y-%m-%d)"
time_utc="$(date -u +%H%M%S)"
run_name="${time_utc}-${actuation_mode}"
if [[ -n "${label}" ]]; then
  run_name="${run_name}-${label}"
fi
run_dir="${results_root}/${exp_name}/${date_utc}/${run_name}"
export EVAL_RUN_DIR="${run_dir}"

mkdir -p "${run_dir}"

git_commit="$(git -C "${repo_root}" rev-parse HEAD)"
if git -C "${repo_root}" diff --quiet && git -C "${repo_root}" diff --cached --quiet; then
  git_dirty="false"
else
  git_dirty="true"
fi

{
  printf 'EXP_NAME=%q\n' "${exp_name}"
  printf 'ACTUATION_MODE=%q\n' "${actuation_mode}"
  printf 'LABEL=%q\n' "${label}"
  printf 'DATE_UTC=%q\n' "${date_utc}"
  printf 'TIME_UTC=%q\n' "${time_utc}"
  printf 'RUN_DIR=%q\n' "${run_dir}"
  printf 'HOSTNAME=%q\n' "$(hostname)"
  printf 'KERNEL_RELEASE=%q\n' "$(uname -r)"
  printf 'GIT_COMMIT=%q\n' "${git_commit}"
  printf 'GIT_DIRTY=%q\n' "${git_dirty}"
  printf 'OPERATOR=%q\n' "${USER:-unknown}"
  printf 'WORKTREE=%q\n' "${repo_root}"
} > "${run_dir}/metadata.env"

if [[ ${#command[@]} -gt 0 ]]; then
  printf '%q ' "${command[@]}" > "${run_dir}/command.txt"
  printf '\n' >> "${run_dir}/command.txt"
else
  printf '# no command supplied\n' > "${run_dir}/command.txt"
fi

cat > "${run_dir}/notes.md" <<'EOF'
# Run Notes

- Host topology:
- Isolated / reserved cores:
- Workload description:
- Expected result(s):
- Extra notes:
EOF

printf '[eval-run] created %s\n' "${run_dir}"

if [[ ${#command[@]} -eq 0 ]]; then
  printf '[eval-run] no command supplied; scaffold only\n'
  exit 0
fi

stdout_log="${run_dir}/stdout.log"
stderr_log="${run_dir}/stderr.log"

printf '[eval-run] executing: '
printf '%q ' "${command[@]}"
printf '\n'

(
  cd "${repo_root}"
  "${command[@]}"
) > >(tee "${stdout_log}") 2> >(tee "${stderr_log}" >&2)
