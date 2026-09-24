#!/usr/bin/env python3
"""Report all-attempt coverage and repetition ranges without inventing tails."""
import argparse,collections,json,pathlib,statistics
p=argparse.ArgumentParser();p.add_argument('root',type=pathlib.Path);p.add_argument('--calibration',type=pathlib.Path);a=p.parse_args()
rows=json.loads((a.root/'metrics.json').read_text());manifest=json.loads((a.root/'manifest.json').read_text());good=[r for r in rows if r['status']=='complete']
groups=collections.defaultdict(list)
for r in good:groups[r['wait_us'],r['rounds'],r['configuration']].append(r)
def fmt(rs,key,scale=1):
 vals=[r[key]/scale for r in rs if r.get(key) is not None]
 return 'unavailable' if not vals else f'{statistics.median(vals):.2f} [{min(vals):.2f}, {max(vals):.2f}]'
lines=['# Within-invocation resource efficiency','',
 f'{len(rows)} attempted / {len(manifest["trials"])} planned trials; {len(good)} completed; {len(rows)-len(good)} failed or unanalyzable.',
 '','All values below are medians across independent trials, followed by the observed trial range. They are conditional on trial completion. Each p99 requires 10,000 completed invocations in that trial.',
 '', '| I/O wait, us | Iterations/worker | Configuration | Repetitions | HP samples min–max | HP p50, us | HP p99, us | LP million rows/s |',
 '| ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: |']
for (wait,n,cfg),rs in sorted(groups.items()):
 counts=[r['hp_completed'] for r in rs]
 lines.append(f'| {wait} | {n} | {cfg} | {len(rs)} | {min(counts)}–{max(counts)} | {fmt(rs,"latency_p50_us")} | {fmt(rs,"latency_p99_us")} | {fmt(rs,"lp_rows_per_s",1e6)} |')
lines+=['','## Observed phases','',
 '| Requested wait, us | Iterations/worker | Configuration | Observation, s | Responder p50, us | HP I/O p50, us | HP compute p50, us |',
 '| ---: | ---: | --- | ---: | ---: | ---: | ---: |']
for (wait,n,cfg),rs in sorted(groups.items()):
 lines.append(f'| {wait} | {n} | {cfg} | {fmt(rs,"seconds")} | {fmt(rs,"observed_responder_p50_us")} | {fmt(rs,"io_p50_us")} | {fmt(rs,"compute_p50_us")} |')
lines+=['','## Allocation tradeoff','',
 'Ratios below compare medians across trials. “Near peak” means a dynamic/8:0 p99 ratio at most 1.05; “latency cost” means above 1.10; ratios between those cutoffs denote a modest latency cost. These descriptive cutoffs do not establish statistical equivalence.',
 '', '| I/O wait, us | Iterations/worker | Dynamic / 8:0 p99 | Dynamic / 2:6 p99 | Dynamic / 2:6 LP progress | Region |', '| ---: | ---: | ---: | ---: | ---: | --- |']
regions=[]
for wait,n in sorted({(w,n) for w,n,c in groups}):
 def med(c,k):
  vs=[r[k] for r in groups[wait,n,c] if r.get(k) is not None]
  return statistics.median(vs) if vs else None
 dyn,peak,fixed=(med(c,'latency_p99_us') for c in ['dynamic','fixed8','fixed2'])
 lp,base=med('dynamic','lp_rows_per_s'),med('fixed2','lp_rows_per_s')
 if None in [dyn,peak,fixed,lp,base] or not peak or not fixed or not base:continue
 region='near peak' if dyn/peak<=1.05 else 'latency cost' if dyn/peak>1.10 else 'modest latency cost'
 lines.append(f'| {wait} | {n} | {dyn/peak:.3f} | {dyn/fixed:.3f} | {lp/base:.3f} | {region} |')
 regions.append(dict(wait_us=wait,rounds=n,peak_p99_ratio=dyn/peak,fixed2_p99_ratio=dyn/fixed,lp_ratio=lp/base,region=region))
lines+=['','## Counts and exclusions','',
 f'Correctly completed HP invocations inside the primary windows: {sum(r["hp_completed"] for r in good):,}. Crossing invocations retained separately: {sum(r["hp_crossing"] for r in good):,}.',
 f'Exact-window transfer event counts are available for {sum(r.get("core_transfers") is not None for r in good)}/{len(good)} completed trials. Per-event host logging is disabled in the primary sweep because the overhead check found a material perturbation. Full-trial LC harvest grant decisions, including warmup and drain, total {sum(r.get("trial_lc_harvest_grant_decisions",0) for r in good):,}; these are allocation decisions, not execution endpoints. Full-trial donor-restore faults total {sum(r.get("trial_donor_restore_faults",0) for r in good)}.',
 f'Placement violations in allocation snapshots: {sum(r["placement_violations"] for r in good)}. Trials with insufficient p99 samples: {sum(not r["p99_sufficient"] for r in good)}.',
 '', f'LP counts completed TPC-H partition rows, with no invented partial progress. Fixed 8:0 LP receives no service by design. All three configurations use the same eight-vCPU HP topology and eight workers. The backend is {json.loads((a.root/"metadata.json").read_text())["backend"]}.',
 '', 'End-to-end latency includes TCP trigger, controlled I/O, fan-out, computation, joins, and full result transport. Raw phase durations and observed responder waits are in metrics.csv and the decoded invocation tables.']
if a.calibration:
 v=json.loads((a.calibration/'validation.json').read_text())
 lines+=['','## Physical execution pilot','',f'Calibration: `{a.calibration}`. Accepted: {v["accepted"]}.','',
 '| Trial | HP / LP maximum KVM cores | Additional-core samples | Median runnable-to-execution bound, us |', '| --- | ---: | ---: | ---: |']
 for t in v['traces']:
  lo,hi=t['lower_p50_us'],t['upper_p50_us'];bound='censored' if lo is None else f'{lo:.2f}–{hi:.2f}'
  widths=t['max_simultaneous_kvm_cores'];lines.append(f'| {pathlib.Path(t["path"]).name} | {widths["hp"]} / {widths["lp"]} | {t["reactions"]} | {bound} |')
if (a.root/'diagnostics.json').exists():
 d=json.loads((a.root/'diagnostics.json').read_text())
 lines+=['','## LP recovery and censoring','',
  'Recovery is bounded by the last observed HP KVM exit on a core and the first subsequent mapped LP scan start or completed scan. These bounds include the gap before release and omit earlier useful execution inside an already-running scan; they are not exact release-to-first-instruction delays.',
  '', '| Dynamic trial | Fully / partially mapped HP invocations | No additional core | LP scan-start bounds, n | Median scan-start upper bound, us | Median completed-scan upper bound, us |',
  '| --- | ---: | ---: | ---: | ---: | ---: |']
 for t in d['physical_traces']:
  if t['configuration']!='dynamic':continue
  def val(k):return 'unavailable' if t[k] is None else f'{t[k]:.2f}'
  lines.append(f'| {pathlib.Path(t["trial"]).name} | {t["fully_mapped"]} / {t["partially_mapped"]} | {t["no_additional_core"]} | {t["lp_scan_start_bound_samples"]} | {val("lp_scan_start_bound_p50_us")} | {val("lp_recovery_upper_bound_p50_us")} |')
 lines+=['','Earlier debugging, calibration, overhead, and interrupted sweep roots remain separate from the final comparisons. `diagnostics.json` lists every preserved run root and `failures.json` lists failed attempts with their recorded outcomes. A process-level completion alone does not make an early debugging run valid performance evidence.']
lines+=['','## Scope','',
 'This experiment adds within-invocation phase evidence beyond request-rate bursts. It compares allocation configurations inside HyperFlux. It does not reproduce ServerlessBench unchanged, isolate every transfer component, or establish general serverless compatibility.',
 '', f'Limitations: one outstanding invocation; a helper VM on the shared Packet dataplane; {json.loads((a.root/"metadata.json").read_text())["backend"]} actuation; three repetitions; spawn/join overhead dominates the smallest payload; useful LP recovery is bounded by partition-scan markers rather than the first arithmetic instruction. Kernel execution traces are separate pilots.']
(a.root/'summary.md').write_text('\n'.join(lines)+'\n');(a.root/'regions.json').write_text(json.dumps(regions,indent=2)+'\n');print(a.root/'summary.md')
