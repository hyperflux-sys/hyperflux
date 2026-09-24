#!/usr/bin/env python3
"""Short kFlux-only regression loop; not a benchmark measurement."""
import argparse
import csv
import json
import os
from pathlib import Path
import subprocess
import sys

REPO = Path(__file__).resolve().parents[2]
p = argparse.ArgumentParser(description=__doc__)
p.add_argument('--out-root', required=True, type=Path)
a = p.parse_args()
root = a.out_root.resolve()
cmd = ['bash', str(REPO/'eval/multi-runtime/run.sh'), '--campaign', '--mode', 'smoke',
       '--repetitions', '1', '--cases', 'hyperflux-alone-nospin', '--rates', '25000',
       '--out-root', str(root)]
result = subprocess.run(cmd, cwd=REPO, env=dict(os.environ, COLOCATION_SKIP_BUILD='1'))
if result.returncode:
    raise SystemExit(result.returncode)
with (root/'analysis/attempts.csv').open() as f:
    row = next(csv.DictReader(f))
ratio = float(row['achieved_offered_ratio']) if row['achieved_offered_ratio'] else 0
passed = row['completed'] == 'True' and ratio >= .90 and row.get('lc_errors') == '0'
verdict = dict(passed=passed, threshold=.90, achieved_offered_ratio=ratio,
               p99_us=row.get('p99_us'), reason='Catch severe throughput collapse; full-duration validation remains required')
(root/'diagnostic-verdict.json').write_text(json.dumps(verdict, indent=2)+'\n')
print(json.dumps(verdict), flush=True)
raise SystemExit(0 if passed else 1)
