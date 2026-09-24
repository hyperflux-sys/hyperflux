#!/usr/bin/env python3
import argparse,json,pathlib,statistics
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from collections import defaultdict
p=argparse.ArgumentParser();p.add_argument('root',type=pathlib.Path);p.add_argument('--trace',type=pathlib.Path);a=p.parse_args()
rows=json.loads((a.root/'metrics.json').read_text());good=[r for r in rows if r['status']=='complete'];out=a.root/'figures';out.mkdir(exist_ok=True)
backend=json.loads((a.root/'metadata.json').read_text())['backend']
waits=sorted({r['wait_us'] for r in good});labels={'dynamic':'Dynamic','fixed2':'Fixed 2:6','fixed8':'Fixed 8:0'};colors={'dynamic':'#0072B2','fixed2':'#D55E00','fixed8':'#009E73'}
fig,axes=plt.subplots(len(waits),2,figsize=(10,3.4*len(waits)),squeeze=False)
for row,wait in enumerate(waits):
 for cfg,color in colors.items():
  cells=defaultdict(list)
  for r in good:
   if r['wait_us']==wait and r['configuration']==cfg:cells[r['rounds']].append(r)
  for col,key,style in [(0,'latency_p50_us','--'),(0,'latency_p99_us','-'),(1,'lp_rows_per_s','-')]:
   xs=[];ys=[];lo=[];hi=[]
   for n,rs in sorted(cells.items()):
    vs=[r[key] for r in rs if r.get(key) is not None]
    if not vs:continue
    med=statistics.median(vs);xs.append(n);ys.append(med);lo.append(med-min(vs));hi.append(max(vs)-med)
   axes[row,col].errorbar(xs,ys,yerr=[lo,hi],fmt='o'+style,color=color,label=labels[cfg]+(' p50' if style=='--' else ' p99' if col==0 else ''),capsize=3)
 for col in range(2):
  axes[row,col].set_xscale('log');axes[row,col].set_xlabel('Fixed recurrence iterations per worker, eight workers');axes[row,col].grid(alpha=.2)
  axes[row,col].set_title(f'Requested I/O delay {wait} us');axes[row,col].legend(fontsize=8)
 axes[row,0].set_ylabel('HP invocation latency, us');axes[row,1].set_ylabel('LP completed Q1 rows / second')
fig.suptitle(f'ServerlessBench-inspired phase sweep ({backend})')
fig.text(.5,.005,'Median across repetitions; bars show observed min–max. p99 requires at least 10,000 invocations per trial.',ha='center',fontsize=8)
fig.tight_layout(rect=[0,.03,1,.95])
for ext in ['png','pdf']:fig.savefig(out/f'duration-sweep.{ext}',dpi=180)
plt.close(fig)
if a.trace:
 trace=json.loads(a.trace.read_text());events=trace['events']
 if not events:raise ValueError('trace has no correlated application records')
 first=events[len(events)//2];left=first['io_start_ns'];right=left+3_000_000
 (a.root/'phase-trace-window.json').write_text(json.dumps(dict(source=str(a.trace.resolve()),left_ns=left,right_ns=right,clock_uncertainty_ns=trace['clock_uncertainty_ns'],events=[e for e in events if e['io_start_ns']<=right and e['compute_end_ns']>=left],execution_spans=[s for s in trace['execution_spans'] if s['start_ns']<=right and s['end_ns']>=left]),indent=2)+'\n')
 fig,(ph,cores)=plt.subplots(2,1,figsize=(10,4.5),sharex=True,gridspec_kw={'height_ratios':[1,3]})
 for e in events:
  if e['io_start_ns']>right or e['compute_end_ns']<left:continue
  for start,end,color,label in [(e['io_start_ns'],e['io_end_ns'],'#56B4E9','TCP wait'),(e['compute_start_ns'],e['compute_end_ns'],'#E69F00','compute')]:
   ph.broken_barh([((start-left)/1e6,(end-start)/1e6)],(.1,.8),facecolors=color)
 ph.set_yticks([.5],['HP phase']);ph.set_title(f'{backend}: blue TCP wait; orange fan-out, computation and join')
 for span in trace['execution_spans']:
  if span['vm']=='peer' or span['start_ns']>right or span['end_ns']<left:continue
  lo=max(left,span['start_ns']);hi=min(right,span['end_ns']);color='#0072B2' if span['vm']=='hp' else '#999999'
  cores.broken_barh([((lo-left)/1e6,(hi-lo)/1e6)],(span['core']-.4,.8),facecolors=color)
 cores.set_yticks(range(2,10));cores.set_ylabel('Physical core');cores.set_xlabel('Time, ms');cores.set_xlim(0,(right-left)/1e6)
 cores.set_title('KVM execution spans: HP blue, LP gray; white is outside KVM');fig.tight_layout()
 for ext in ['png','pdf']:fig.savefig(out/f'phase-trace.{ext}',dpi=180)
