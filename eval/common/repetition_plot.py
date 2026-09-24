#!/usr/bin/env python3
"""Figures from independent attempts."""
import argparse
import csv
import json
import hashlib
from pathlib import Path
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt


def errorbar(ax, x, stats, label, color=None, linestyle="-", marker="o"):
    triples=[(xx,s) for xx,s in zip(x,stats) if s['median'] is not None]
    if not triples:
        ax.plot([], [], label=label+' (no valid latency)', color=color)
        return
    xx, ss=zip(*triples)
    ax.errorbar(xx,[s['median'] for s in ss],
                yerr=[[s['median']-s['q1'] for s in ss],[s['q3']-s['median'] for s in ss]],
                marker=marker,capsize=2,label=label,linewidth=1,color=color,linestyle=linestyle)


def plot(root):
    campaign=json.loads((root/'campaign.json').read_text())
    summary=json.loads((root/'analysis/summary.json').read_text())
    out=root/'analysis/figures'
    out.mkdir(exist_ok=True)
    plot_source=Path(__file__).read_bytes()
    suite=campaign['suite']
    if suite=='multi-runtime':
        fig,axes=plt.subplots(1,2,figsize=(12,4))
        lp=axes[1].twinx()
        for index, case in enumerate(dict.fromkeys(s['case'] for s in summary)):
            group=sorted([s for s in summary if s['case']==case],key=lambda s:s['rate'])
            ax=axes[0 if 'alone' in case else 1]
            count=f"{sum(s['latency_valid'] for s in group)}/{sum(s['planned'] for s in group)} valid"
            errorbar(ax,[s['rate']/1000 for s in group],[s['p99_us'] for s in group],case+'; '+count,color=f'C{index}')
            if ax is axes[1]:
                if any(s['lp_throughput']['n'] for s in group):
                    errorbar(lp,[s['rate']/1000 for s in group],[s['lp_throughput'] for s in group],case+' LP',color=f'C{index}',linestyle=':',marker='^')
            for s in group:
                if s['latency_valid'] < s['planned']:
                    ax.annotate(f"{s['latency_valid']}/{s['planned']}",
                                (s['rate']/1000,.025+.04*(index%4)),xycoords=ax.get_xaxis_transform(),fontsize=6,color=f'C{index}')
        lp.set_ylabel('LP requests/s, triangles and dotted lines')
        lp.legend(loc='lower right',fontsize=6)
        for ax,title in zip(axes,['Isolated','Colocated']):
            ax.set(title=title,xlabel='Offered Krequests/s',ylabel='HP p99 RTT (µs)')
            ax.legend(fontsize=6)
    elif suite=='bursty':
        path=root/'analysis/phase-summary.json'
        if not path.exists():
            return
        phases=json.loads(path.read_text())
        names=[f'{p}{i}' for i in range(1,5) for p in ['low','high','peak']]
        fig,axes=plt.subplots(2,1,figsize=(12,6),sharex=True)
        for case in dict.fromkeys(s['case'] for s in phases):
            group=sorted([s for s in phases if s['case']==case],key=lambda s:names.index(s['phase']))
            x=[names.index(s['phase']) for s in group]
            peak=next(s for s in group if s['phase']=='peak1')
            label=f"{case}; completed {peak['completed']}/{peak['planned']}; peak1 valid {peak['latency_valid']}/{peak['completed']}"
            for ax,key in zip(axes,['recorded_p99_us','achieved_offered_ratio']):
                errorbar(ax,x,[s[key] for s in group],label)
            for xx, row in zip(x,group):
                if row['latency_valid'] < row['completed'] and row['recorded_p99_us']['median'] is not None:
                    axes[0].scatter([xx],[row['recorded_p99_us']['median']],marker='x',color='black',s=25,zorder=5)
        for ax in axes:
            ax.axvspan(1.8,2.2,color='grey',alpha=.15)
        handles, labels = axes[0].get_legend_handles_labels()
        fig.legend(handles, labels, loc='upper center', bbox_to_anchor=(.5,.96), ncol=2, fontsize=7)
        axes[0].set_yscale('log')
        axes[0].set_ylabel('Reply-cohort phase p99 (µs, log scale)')
        axes[0].set_title('Crosses: fewer than all completed runs reach 99% completed/offered',fontsize=8)
        axes[1].set(ylabel='Completed / offered',xticks=range(12),xticklabels=names)
    else:
        fig,axes=plt.subplots(1,3,figsize=(13,4))
        for ax,case in zip(axes,['memcached-tpch','webserver-tpch','tpch-x264']):
            for arm in ['isolated','colocated']:
                group=sorted([s for s in summary if s['case']==case and s['arm']==arm],key=lambda s:s['rate'])
                errorbar(ax,[s['rate'] for s in group],[s['p99_us'] for s in group],arm)
            ax.set(title=case,xlabel='Offered requests/s',ylabel='HP p99 (µs)')
            ax.legend()
    qualification='phase p99 describes recorded replies' if suite=='bursty' else 'latency conditional on validity'
    fig.suptitle(f"{campaign['repetitions']} independent repetition(s): median and quartiles; {qualification}",fontsize=10)
    fig.tight_layout(rect=(0,0,1,.86) if suite=='bursty' else (0,0,1,1))
    for suffix in ['png','pdf']:
        fig.savefig(out/f'{suite}-candidate.{suffix}',dpi=160)
    plt.close(fig)
    selected=json.loads((root/'analysis/illustrative-traces.json').read_text())['selected']
    trace_inputs = []
    def render_trace(attempt_id, target, title):
        extracted=root/'analysis/extracted'/attempt_id
        trace=extracted/('timeseries.csv' if suite=='bursty' else 'core_usage.csv')
        if not trace.exists():
            return
        trace_inputs.append(trace)
        with trace.open() as f:
            data=list(csv.DictReader(f))
        fig,ax=plt.subplots(figsize=(10,3))
        if suite=='bursty':
            points=[r for r in data if r.get('p99_us')]
            ax.plot([float(r['bucket_start_s']) for r in points], [float(r['p99_us']) for r in points])
            ax.set(xlabel='Measured time (s)',ylabel='Bucket p99 (µs)')
        else:
            for role in sorted({r['role'] for r in data}):
                points=[r for r in data if r['role']==role]
                ax.step(range(len(points)),[float(r['active_core_count']) for r in points],where='post',label=role)
            ax.set(xlabel='Allocation sample index',ylabel='Active cores')
            ax.legend()
        ax.set_title(title,fontsize=9)
        fig.tight_layout()
        fig.savefig(target,dpi=160)
        plt.close(fig)

    for case, attempt_id in selected.items():
        render_trace(attempt_id, out/(case+'-illustrative.png'), 'Illustrative only: '+attempt_id)
    if suite in {'bursty','colocation-sweep'}:
        individual=out/'individual-traces'
        individual.mkdir(exist_ok=True)
        for attempt in campaign['plan']:
            finish_path=root/'attempts'/attempt['id']/'finished.json'
            finish=json.loads(finish_path.read_text()) if finish_path.exists() else {}
            status='completed' if finish.get('exit_code')==0 and not finish.get('timed_out') else 'failed or incomplete'
            render_trace(attempt['id'], individual/(attempt['id']+'.png'),
                         'Individual execution ('+status+'): '+attempt['id'])
    # Every raw run remains visible in a supplementary plot, including invalid runs.
    with (root/'analysis/attempts.csv').open() as f:
        records=list(csv.DictReader(f))
    fig,ax=plt.subplots(figsize=(12,4))
    for i,r in enumerate(records):
        if r.get('p99_us'):
            ax.scatter(i,float(r['p99_us']),marker='o' if r['latency_valid']=='True' else 'x',color='C0' if r['latency_valid']=='True' else 'C3')
    ax.set(xlabel='Planned attempt order',ylabel='Per-run HP p99 (µs)',title='All recorded run values; crosses denote latency-invalid or failed attempts')
    fig.tight_layout()
    fig.savefig(out/'all-run-points.png',dpi=160)
    plt.close(fig)
    inputs=[root/'campaign.json', root/'analysis/summary.json',
            root/'analysis/attempts.csv', root/'analysis/illustrative-traces.json']
    if suite=='bursty':
        inputs.append(root/'analysis/phase-summary.json')
    inputs.extend(trace_inputs)
    (out/'source').mkdir(exist_ok=True)
    (out/'source/repetition_plot.py').write_bytes(plot_source)
    (out/'figure-provenance.json').write_text(json.dumps(dict(
        plot_script_snapshot='source/repetition_plot.py',
        plot_script_sha256=hashlib.sha256(plot_source).hexdigest(),
        summary_sha256=hashlib.sha256((root/'analysis/summary.json').read_bytes()).hexdigest(),
        input_sha256={str(p.relative_to(root)):hashlib.sha256(p.read_bytes()).hexdigest()
                      for p in inputs}),indent=2)+'\n')


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--root',required=True,type=Path)
    plot(p.parse_args().root)
