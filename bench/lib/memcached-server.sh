# shellcheck shell=bash
# Choose the memcached that a Linux system runs.
#
#   MEMCACHED_SERVER=stock          upstream memcached with our timing patch (default)
#   MEMCACHED_SERVER=ours           the server of the FluxOS guest, built for Linux
#   MEMCACHED_SERVER_MODEL=thread   for ours: a thread per connection, as in the
#                                   FluxOS guest (default)
#   MEMCACHED_SERVER_MODEL=epoll    for ours: THREADS threads that share the connections
#
# Needs REPO_ROOT.

MEMCACHED_SERVER="${MEMCACHED_SERVER:-stock}"
MEMCACHED_SERVER_MODEL="${MEMCACHED_SERVER_MODEL:-thread}"

case "${MEMCACHED_SERVER}:${MEMCACHED_SERVER_MODEL}" in
  stock:thread | ours:thread | ours:epoll) ;;
  stock:epoll)
    echo "ERROR: MEMCACHED_SERVER_MODEL=epoll needs MEMCACHED_SERVER=ours" >&2
    exit 1
    ;;
  *)
    echo "ERROR: MEMCACHED_SERVER must be stock or ours, and MEMCACHED_SERVER_MODEL thread or epoll; got ${MEMCACHED_SERVER} and ${MEMCACHED_SERVER_MODEL}" >&2
    exit 1
    ;;
esac

# Added to names of results and images. Empty for stock, so old names stay valid.
memcached_server_suffix() {
  case "${MEMCACHED_SERVER}:${MEMCACHED_SERVER_MODEL}" in
    ours:thread) printf '%s' -ours ;;
    ours:epoll) printf '%s' -ours-epoll ;;
  esac
}

# memcached_server_build OUT_DIR: build the server and print its path. The build
# log goes to OUT_DIR.
memcached_server_build() {
  local log bin apps="${REPO_ROOT}/hyperflux/apps/memcached_hyperflux"
  if [[ "${MEMCACHED_SERVER}" == "ours" ]]; then
    log="$1/build-memcached-linux.log"
    bin="${CARGO_TARGET_DIR:-${apps}/target}/x86_64-unknown-linux-gnu/release/memcached-linux"
    (cd "${apps}" && cargo build -p memcached-linux --release --target x86_64-unknown-linux-gnu) \
      >"${log}" 2>&1 || bin=""
  else
    log="$1/build-upstream.log"
    bin="$("${REPO_ROOT}/eval/memcached/scripts/build-upstream.sh" 2>"${log}")" || bin=""
  fi
  if [[ ! -x "${bin}" ]]; then
    echo "ERROR: could not build the ${MEMCACHED_SERVER} memcached server; see ${log}" >&2
    return 1
  fi
  printf '%s\n' "${bin}"
}

# memcached_server_rootfs DIR: the default guest image. Each server has its own,
# because runs can reuse an image.
memcached_server_rootfs() {
  if [[ "${MEMCACHED_SERVER}" == "ours" ]]; then
    printf '%s\n' "$1/rootfs-ours.ext4"
  else
    printf '%s\n' "$1/rootfs.ext4"
  fi
}

# memcached_server_rootfs_is_old IMAGE SERVER_BIN: whether to rebuild an image
# that a run would like to reuse. Upstream memcached does not change, but every
# run builds it again, so its time says nothing.
memcached_server_rootfs_is_old() {
  [[ ! -r "$1" ]] ||
    [[ "${MEMCACHED_SERVER}" == "ours" && ("$2" -nt "$1" ||
      "${REPO_ROOT}/bench/fc-memcached/guest/init.sh" -nt "$1") ]]
}

# memcached_server_rootfs_env SERVER_BIN: the variable that tells build-rootfs.sh
# which server to put in the image.
memcached_server_rootfs_env() {
  if [[ "${MEMCACHED_SERVER}" == "ours" ]]; then
    printf 'MEMCACHED_LINUX_BIN=%s\n' "$1"
  else
    printf 'MEMCACHED_UPSTREAM_BIN=%s\n' "$1"
  fi
}

memcached_server_boot_args() {
  printf ' fc_memcached_server=%s fc_memcached_server_model=%s' \
    "${MEMCACHED_SERVER}" "${MEMCACHED_SERVER_MODEL}"
}

# The lines that record the server in run.env.
memcached_server_run_env() {
  printf 'memcached_server=%s\n' "${MEMCACHED_SERVER}"
  if [[ "${MEMCACHED_SERVER}" == "ours" ]]; then
    printf 'memcached_server_model=%s\n' "${MEMCACHED_SERVER_MODEL}"
  fi
}
