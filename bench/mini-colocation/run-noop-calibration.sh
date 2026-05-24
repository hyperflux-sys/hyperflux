#!/usr/bin/env bash
# Deprecated same-path noop calibration wrapper.

set -euo pipefail

cat >&2 <<'EOF'
[mini-colocation-noop-calibration] ERROR: noop calibration is deprecated.

Use RX-ready server timing from the normal mini-colocation harness instead:

  bench/mini-colocation/run.sh --mode fc-static --lc memcached --be x264 ...
  bench/mini-colocation/run.sh --mode hyperflux --lc memcached --be x264 ...

The memcached summaries now report server_rx_ready_to_reply_start_* fields,
which replace the old memcached-minus-noop residual measurement.
EOF

exit 2
