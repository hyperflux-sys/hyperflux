#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

cat >&2 <<'EOF'
[memcached][build] build-upstream-static.sh is a compatibility wrapper.
[memcached][build] v1 builds a host-linked upstream daemon; rootfs packaging will carry runtime libraries.
EOF

exec "${SCRIPT_DIR}/build-upstream.sh" "$@"
