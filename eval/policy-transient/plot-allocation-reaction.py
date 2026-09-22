#!/usr/bin/env python3
"""Supplementary sampled-allocation endpoint, keeping independent runs explicit."""
import argparse,csv,statistics
from pathlib import Path
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
p=argparse.ArgumentParser();p.add_argument('--root',type=Path,required=True);a=p.parse_args()
root=a.root.resolve()
if not root.is_relative_to(Path(__file__).resolve().parents[2]/'results'):
 raise ValueError('output root must be under results/')
trans=list(csv.DictReader((root/'transitions.csv').open()))
metrics=list(csv.DictReader((root/'metrics.csv').open()))
accepted={r['result_dir'] for r in metrics if r['status']=='ok' and not r.get('analysis_exclusion')}
groups={}
for r in trans:
 if r['result_dir'] not in accepted:continue
 key=tuple(r[k] for k in ['workload','axis','value','trial_id','result_dir','transition'])
 groups.setdefault(key,[]).append(r)
rows=[]
for key,group in groups.items():
 vals=[float(r['first_observed_capacity_increase_us']) for r in group if r.get('first_observed_capacity_increase_us')]
 rows.append(dict(zip(['workload','axis','value','trial_id','result_dir','transition'],key),phase_count=len(group),observed_increase_count=len(vals),run_median_us=statistics.median(vals) if vals else ''))
out=root/'figures';out.mkdir(exist_ok=True)
with (root/'sampled-allocation-reaction.csv').open('w') as f:
 w=csv.DictWriter(f,fieldnames=['workload','axis','value','trial_id','result_dir','transition','phase_count','observed_increase_count','run_median_us']);w.writeheader();w.writerows(rows)
for workload in sorted({r['workload'] for r in rows}):
 fig,axs=plt.subplots(2,3,figsize=(10,5),constrained_layout=True)
 for c,axis in enumerate(['policy-interval','min-hold','cooldown']):
  for y,direction in enumerate(['up','down']):
   ax=axs[y,c];sel=[r for r in rows if r['workload']==workload and r['axis']==axis and r['transition']==direction]
   values=sorted({int(r['value']) for r in sel})
   if not values: ax.text(.5,.5,'No measurements',transform=ax.transAxes,ha='center',fontsize=9)
   for i,value in enumerate(values):
    runs=[r for r in sel if int(r['value'])==value];samples=[r['run_median_us']/1000 for r in runs if r['run_median_us']!='']
    if samples:
     median=statistics.median(samples)
     q=statistics.quantiles(samples,n=4,method='inclusive') if len(samples)>1 else [median]*3
     ax.errorbar(i,median,yerr=[[median-q[0]],[q[2]-median]],fmt='o',capsize=3)
    observed=sum(r['observed_increase_count'] for r in runs);total=sum(r['phase_count'] for r in runs)
    ax.text(i,.02,f'{observed}/{total}',transform=ax.get_xaxis_transform(),rotation=90,fontsize=6)
   ax.set_xticks(range(len(values)),[str(v) for v in values],rotation=45,fontsize=7)
   ax.set_title(f'{axis} ({"ms" if axis=="cooldown" else "us"}), {direction}');ax.set_ylabel('Observed capacity increase (ms)');ax.grid(alpha=.2)
 fig.suptitle(workload+': run medians and IQR; nominal 100 ms snapshots; labels=observed/total phases',fontsize=9)
 for ext in ['png','pdf']:fig.savefig(out/f'{workload}-sampled-allocation-reaction.{ext}',dpi=160)
 plt.close(fig)
