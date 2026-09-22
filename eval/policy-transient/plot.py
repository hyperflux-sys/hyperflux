#!/usr/bin/env python3
"""Absolute policy sensitivity and all-attempt failure plots."""
import argparse
import csv
from pathlib import Path
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--root', type=Path, required=True)
    a = p.parse_args()
    rows = list(csv.DictReader((a.root/'metrics-median.csv').open()))
    metrics = [('up_first_p99_us','HP transition p99 (us)'),
               ('up_first_harvest_us','Phase boundary to harvest start (us)'),
               ('lp_queries_per_s','LP Q1 completions/s'),
               ('cores_transferred_per_s','Transferred cores/s')]
    out = a.root/'figures'
    out.mkdir(exist_ok=True)
    for workload in sorted({r['workload'] for r in rows}):
        fig, axes = plt.subplots(5,3,figsize=(10,10),squeeze=False, constrained_layout=True)
        for col, axis in enumerate(['min-hold','policy-interval','cooldown']):
            data = sorted([r for r in rows if r['workload']==workload and r['axis']==axis],key=lambda r:int(r['value']))
            for i,(key,label) in enumerate(metrics):
                ax=axes[i,col]
                if i == 0 and workload == 'memcached' and data and all(r.get('admission_profile') == 'pooled-transitions' for r in data):
                    key,label='up_pooled_first_p99_us','HP pooled transition p99 (us)'
                valid=[r for r in data if r.get(key+'_median')]
                x=list(range(len(data)))
                if not valid:
                    ax.text(.5,.5,'No accepted measurements',transform=ax.transAxes,ha='center',fontsize=8)
                for j,r in enumerate(data):
                    if r not in valid: continue
                    y=float(r[key+'_median']);lo=float(r.get(key+'_p25') or y);hi=float(r.get(key+'_p75') or y)
                    ax.errorbar(j,y,yerr=[[max(0,y-lo)],[max(0,hi-y)]],fmt='o',capsize=3,color='C0')
                ax.set_ylabel(label,fontsize=8);ax.grid(alpha=.2)
                ax.set_xticks(x,[r['value'] for r in data],rotation=45,fontsize=7)
                if i==0: ax.set_title(axis+(' (ms)' if axis=='cooldown' else ' (us)'))
            ax=axes[4,col]
            ax.bar(range(len(data)),[float(r['failure_rate']) for r in data],color='C3')
            for j,r in enumerate(data):
                ax.text(j,.05,f'{r["failed_attempts"]}/{r["repetitions"]}; excluded {r.get("excluded_attempts",0)}',rotation=90,fontsize=7)
            ax.set_ylim(0,1.1);ax.set_ylabel('Failed attempts / all attempts',fontsize=8)
            ax.set_xticks(range(len(data)),[r['value'] for r in data],rotation=45,fontsize=7)
        fig.suptitle(workload+'; median and IQR across independent successful trials')
        for ext in ['png','pdf']: fig.savefig(out/f'{workload}.{ext}',dpi=160)
        plt.close(fig)


if __name__=='__main__': main()
