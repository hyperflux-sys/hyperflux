#!/usr/bin/env python3
"""Run isolated same-host Packet trials. Never configures the host or installs software."""
import argparse, datetime, fcntl, hashlib, json, os, pathlib, random, shlex, shutil, signal, socket, subprocess, sys, time
ROOT=pathlib.Path(__file__).resolve().parents[2]
HERE=pathlib.Path(__file__).resolve().parent
HOST=ROOT/'hyperflux/target/release/fluxion'
BINS=HERE/'guest/target/x86_64-unknown-none/release'
KFLUX_MODULE=ROOT/'hyperflux/kflux/kflux.ko'
POLICY={'FLUXION_POLL_US':'10','FLUXION_MIN_HOLD_US':'100','FLUXION_COOLDOWN_MS':'500','FLUXION_GRANT_THRESHOLD_NS':'10000','FLUXION_WARMUP_GRACE_MS':'2000'}

def save(path, obj): path.write_text(json.dumps(obj,indent=2)+'\n')
def command(args): return subprocess.check_output(args,cwd=ROOT,text=True).strip()

def live_mount(path):
    data=json.loads(command(['findmnt','--target',str(path),'--json','--output','TARGET,SOURCE,FSTYPE,OPTIONS']))
    mount=data['filesystems'][0]
    options=set(mount['options'].split(','))
    if mount['fstype'].startswith(('nfs','cifs','smb','fuse.sshfs')) or 'sync' in options:
        raise RuntimeError('live results require local asynchronous storage: '+str(mount))
    return mount

def module_loaded():
    return any(line.split()[0]=='kflux' for line in pathlib.Path('/proc/modules').read_text().splitlines())

def rpc(sock, cmd, **kw):
    with socket.socket(socket.AF_UNIX) as s:
        s.settimeout(10); s.connect(str(sock)); s.sendall(json.dumps(dict(cmd=cmd,**kw)).encode()+b'\n'); s.shutdown(socket.SHUT_WR)
        data=bytearray()
        while True:
            b=s.recv(1024*1024)
            if not b: break
            data.extend(b)
    r=json.loads(data)
    if not r['success']: raise RuntimeError(r)
    return r.get('data')

def cpu_times():
    return {line.split()[0]:list(map(int,line.split()[1:])) for line in pathlib.Path('/proc/stat').read_text().splitlines() if line.startswith('cpu') and line[3:4].isdigit()}

def preflight():
    pool=list(range(2,10)); seen=set()
    allowed=os.sched_getaffinity(0)
    try:
        for c in range(13): os.sched_setaffinity(0,{c})
    finally:
        os.sched_setaffinity(0,allowed)
    for c in pool:
        topo=pathlib.Path(f'/sys/devices/system/cpu/cpu{c}/topology')
        key=((topo/'physical_package_id').read_text(),(topo/'core_id').read_text())
        if key in seen: raise RuntimeError('workload CPUs share a physical core')
        seen.add(key)
    fd=os.open('/dev/kvm',os.O_RDWR); os.close(fd)
    return {c:pathlib.Path(f'/sys/devices/system/cpu/cpu{c}/topology/thread_siblings_list').read_text().strip() for c in pool}

def metadata(storage):
    return dict(commit=command(['git','rev-parse','HEAD']), dirty=command(['git','status','--short']),
        host=command(['hostname']), kernel=command(['uname','-a']), cmdline=pathlib.Path('/proc/cmdline').read_text(),
        topology=command(['lscpu','-e=CPU,CORE,SOCKET,ONLINE']),
        binaries={n:hashlib.sha256((BINS/n).read_bytes()).hexdigest() for n in ['hp','lp','peer']},
        dataset_sha256={p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in (ROOT/'eval/tpch/dataset/sf-0.1').iterdir() if p.is_file()},
        guest_binary_source=str(BINS),host_binary_source=str(HOST),backend='kflux',live_storage=storage,
        kflux_module_sha256=hashlib.sha256(KFLUX_MODULE.read_bytes()).hexdigest(),
        workload_cores=list(range(2,10)),helper_core=10,orchestrator_core=12,control_core=0,dataplane_core=1,net_core=11,
        policy=POLICY,guest_memory_mb={'hp':1024,'lp':256,'peer':1024})

def trial(out, cfg, rounds, wait, seconds, trace, kernel_trace=False, repetition=None, telemetry=True):
    out.mkdir(parents=True,exist_ok=False)
    sock_dir=pathlib.Path('/tmp')/f'hf-resource-{os.getpid()}-{out.name}'
    sock_dir.mkdir(mode=0o700)
    sock=sock_dir/'fluxion.sock'
    argv=[str(out.parent/'binaries/fluxion'),'--control-core','0','--dataplane-core','1','--net-core','11',
          '--allowed-cores','2-10','--socket',str(sock),'--actuation-backend','kflux','--telemetry-output',str(out/'allocation.jsonl')]
    if not telemetry: argv=argv[:-2]
    env=os.environ.copy();env.update(POLICY);env['HF_DISABLE_WARM_POOL']='1';env['HF_EXPERIMENT_EMPTY_CORE_SET']='1'
    save(out/'scenario.json',dict(configuration=cfg,rounds=rounds,wait_us=wait,seconds=seconds,trace=trace,kernel_trace=kernel_trace,repetition=repetition,telemetry=telemetry,backend='kflux',command=argv))
    logs=open(out/'daemon.log','w'); proc=None; samples=[]; perf=None
    outcome=dict(status='failed',errors=[]); cpu_start=cpu_times()
    try:
        launch=['sudo','-n','env']+[f'{key}={env[key]}' for key in [*POLICY,'HF_DISABLE_WARM_POOL','HF_EXPERIMENT_EMPTY_CORE_SET']]+argv
        proc=subprocess.Popen(launch,cwd=ROOT,env=env,stdout=logs,stderr=subprocess.STDOUT,start_new_session=True)
        deadline=time.monotonic()+20
        while not sock.exists():
            if proc.poll() is not None: raise RuntimeError('daemon exited')
            if time.monotonic()>deadline: raise TimeoutError('daemon socket')
            time.sleep(.05)
        save(out/'info-start.json',rpc(sock,'info'))
        def create(name,cores,priority,ip,width=8):
            return rpc(sock,'create',name=name,max_cores=width,memory_mb=256 if name=='lp' else 1024,priority=priority,
                guaranteed_cores=0,spinning_vcpus=0,allowed_cores=cores,
                net=dict(mode='packet',ipv4=0x0a4d0000+ip,netmask=0xffffff00,gateway=0,mac=[2,0,0,0,77,ip]))
        def boot(name,settings,dirs=[]):
            return rpc(sock,'boot',vm=name,elf_path=str(out.parent/'binaries'/name),env=[[k,str(v)] for k,v in settings.items()],attached_dirs=dirs)
        create('hp','2-3' if cfg=='fixed2' else '2-9','latency_critical',2)
        create('peer','10','latency_critical',3,1)
        create('lp','4-9' if cfg=='fixed2' else '2-9','best_effort',4)
        boot('hp',{})
        lp_seconds=seconds+12
        boot('lp',{'LP_SECONDS':lp_seconds,'TRACE':int(trace)},[dict(label='data',host_path=str(ROOT/'eval/tpch/dataset/sf-0.1'))])
        time.sleep(3)
        if cfg=='fixed8':
            save(out/'zero-partition.json',rpc(sock,'set_core_set',vm='lp',allowed_cores='none'))
        boot('peer',dict(ROUNDS=rounds,WAIT_US=wait,SECONDS=seconds,WARMUP_SECONDS=3,TRACE=int(trace)))
        for name in ['hp','lp','peer']:
            save(out/f'{name}-clocks.json',rpc(sock,'bench_metrics',vm=name))
        save(out/'clock-start.json',json.loads(command([str(HERE/'clock/target/release/resource-efficiency-clock')])))
        # Peer has a three-second warm-up. Start the one-second KVM trace
        # after that interval so it overlaps measured worker records.
        trace_start=time.monotonic()+3.5
        done=False; deadline=time.monotonic()+seconds+30
        while time.monotonic()<deadline:
            if kernel_trace and perf is None and time.monotonic()>=trace_start:
                perf_log=open(out/'perf.log','w')
                perf=subprocess.Popen(['sudo','-n','perf','record','-a','-C','2-10','--clockid','monotonic_raw',
                    '-m','1024','-e','kvm:kvm_entry','-e','kvm:kvm_exit','-o',str(out/'perf.data'),'--','sleep','1.0'],stdout=perf_log,stderr=perf_log)
            samples.append(dict(monotonic_ns=time.monotonic_ns(),metrics=rpc(sock,'metrics')))
            peer=rpc(sock,'serial_output',vm='peer')['output']
            if 'PEER_DONE' in peer:
                (out/'peer.log').write_text(peer); done=True; break
            if 'PANIC' in peer or 'panicked' in peer: raise RuntimeError('peer panic')
            if len(samples)%10==0:
                for vm in ['hp','lp']:
                    diagnostic=rpc(sock,'serial_output',vm=vm)['output']
                    if 'PANIC' in diagnostic or 'panicked' in diagnostic: raise RuntimeError(vm+' panic')
            time.sleep(.1)
        if not done: raise TimeoutError('peer completion')
        save(out/'samples.json',samples)
        if cfg=='fixed8': rpc(sock,'set_core_set',vm='lp',allowed_cores='2-9')
        if True:
            deadline=time.monotonic()+30
            while time.monotonic()<deadline:
                lp=rpc(sock,'serial_output',vm='lp')['output']
                if 'LP_DONE' in lp: break
                time.sleep(.25)
            else: raise TimeoutError('LP completion')
        for name in ['hp','lp','peer']:
            (out/f'{name}.log').write_text(rpc(sock,'serial_output',vm=name)['output'])
            save(out/f'{name}-clocks.json',rpc(sock,'bench_metrics',vm=name))
        save(out/'info-end.json',rpc(sock,'info'))
        outcome['status']='complete'
    except BaseException as e:
        outcome['errors'].append(repr(e))
        if sock.exists():
            for name in ['hp','lp','peer']:
                try: (out/f'{name}.log').write_text(rpc(sock,'serial_output',vm=name)['output'])
                except Exception: pass
        if not isinstance(e,Exception): raise
    finally:
        save(out/'samples.json',samples)
        if perf:
            try:
                perf.wait(timeout=seconds+10)
                perf_log.close()
                outcome['perf_exit']=perf.returncode
                if perf.returncode==0:
                    with open(out/'execution.trace','w') as f:
                        result=subprocess.run(['sudo','-n','perf','script','--ns','-i',str(out/'perf.data'),'-F','comm,pid,tid,cpu,time,event,trace'],stdout=f,stderr=subprocess.PIPE,text=True)
                    (out/'perf-script.log').write_text(result.stderr)
                    if result.returncode or 'lost' in result.stderr.lower(): outcome['errors'].append('kernel trace failed or lost events')
            except Exception as error:
                outcome['errors'].append('trace cleanup: '+repr(error))
            try:
                subprocess.run(['sudo','-n','chown',f'{os.getuid()}:{os.getgid()}',str(out/'perf.data')],check=True)
            except Exception as error:
                outcome['errors'].append('trace ownership: '+repr(error))
        try: save(out/'clock-end.json',json.loads(command([str(HERE/'clock/target/release/resource-efficiency-clock')])))
        except Exception as error: outcome['errors'].append('clock collection: '+repr(error))
        if proc:
            if proc.poll() is None:
                try: rpc(sock,'shutdown')
                except Exception: pass
                try: proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    subprocess.run(['sudo','-n','kill','-TERM','--',f'-{proc.pid}'],check=True)
                    try: proc.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        subprocess.run(['sudo','-n','kill','-KILL','--',f'-{proc.pid}'],check=True)
                        proc.wait()
            outcome['daemon_exit']=proc.returncode
        cpu_end=cpu_times()
        sibling={}
        for c in range(34,42):
            delta=[b-a for a,b in zip(cpu_start[f'cpu{c}'],cpu_end[f'cpu{c}'])]
            sibling[c]=(sum(delta[:8])-delta[3]-delta[4])/max(1,sum(delta[:8]))
        outcome['sibling_busy_fraction']=sibling
        if max(sibling.values())>.02: outcome['errors'].append('SMT sibling busy fraction exceeded 2%')
        if outcome['errors']: outcome['status']='failed'
        logs.close()
        try:
            sock.unlink(missing_ok=True)
            (sock_dir/'fluxion.pid').unlink(missing_ok=True)
            sock_dir.rmdir()
        except OSError as error:
            outcome['errors'].append('socket cleanup: '+repr(error))
            outcome['status']='failed'
        save(out/'outcome.json',outcome)
    return outcome

def main():
    global BINS,HOST
    p=argparse.ArgumentParser();p.add_argument('--mode',choices=['smoke','sweep'],default='smoke');p.add_argument('--out',type=pathlib.Path)
    p.add_argument('--host-binary',type=pathlib.Path);p.add_argument('--guest-binaries',type=pathlib.Path);p.add_argument('--manifest',type=pathlib.Path);p.add_argument('--rounds',type=int,default=10000);p.add_argument('--wait-us',type=int,default=1000)
    p.add_argument('--seconds',type=int,default=2);p.add_argument('--config',choices=['dynamic','fixed2','fixed8'],default='dynamic');p.add_argument('--no-trace',action='store_true');p.add_argument('--kernel-trace',action='store_true')
    a=p.parse_args()
    if a.guest_binaries:BINS=a.guest_binaries.resolve()
    if a.host_binary:HOST=a.host_binary.resolve()
    signal.signal(signal.SIGTERM,lambda *_:sys.exit(143))
    hidden=[k for k in os.environ if k.startswith(('FLUXION_','HYPERFLUX_'))]
    if hidden: raise SystemExit('Unset ambient runtime overrides: '+', '.join(hidden))
    # Shared with the concurrent policy-transient task. Never unlink lock files.
    lock=open('/tmp/hyperflux-eval.lock','a')
    try: fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
    except BlockingIOError: raise SystemExit('Evaluation host busy: shared experiment lock held')
    if subprocess.run(['pgrep','-x','fluxion'],stdout=subprocess.DEVNULL).returncode==0:
        raise SystemExit('Evaluation host busy: an existing Fluxion process is running')
    topology=preflight()
    os.sched_setaffinity(0,{12})
    stamp=datetime.datetime.now(datetime.timezone.utc)
    out=(a.out or pathlib.Path('/tmp/hyperflux-resource-efficiency')/stamp.strftime('%Y-%m-%d')/stamp.strftime('%H%M%S')).resolve()
    out.parent.mkdir(parents=True,exist_ok=True)
    storage=live_mount(out.parent)
    loaded_here=False
    # Benchmarks never run a TEST_MODE kFlux (it bypasses the capability checks).
    subprocess.run([str(ROOT/'scripts/kflux-require-production.sh'),'--loaded',str(KFLUX_MODULE)],check=True)
    if not module_loaded():
        if command(['modinfo','-F','vermagic',str(KFLUX_MODULE)]).split()[0]!=command(['uname','-r']):
            raise RuntimeError('kFlux module does not match running kernel')
        subprocess.run(['sudo','-n','insmod',str(KFLUX_MODULE)],check=True)
        loaded_here=True
    try:
        return run_locked(a,out,stamp,topology,storage)
    finally:
        if loaded_here:
            subprocess.run(['sudo','-n','rmmod','kflux'],check=True)

def run_locked(a,out,stamp,topology,storage):
    out.mkdir(parents=True,exist_ok=False)
    meta=dict(metadata(storage),sibling_map=topology)
    save(out/'metadata.json',meta)
    env_meta=dict(EXP_NAME='resource-efficiency',ACTUATION_MODE='kflux',DATE_UTC=stamp.strftime('%Y-%m-%d'),TIME_UTC=stamp.strftime('%H%M%S'),HOSTNAME=meta['host'],KERNEL_RELEASE=command(['uname','-r']),GIT_COMMIT=meta['commit'],GIT_DIRTY=str(bool(meta['dirty'])).lower(),RUN_DIR=str(out),WORKTREE=str(ROOT))
    (out/'metadata.env').write_text(''.join(k+'='+shlex.quote(v)+'\n' for k,v in env_meta.items()))
    (out/'notes.md').write_text('ServerlessBench-inspired within-invocation experiment.\n\nEight workload cores: 2-9; helper: 10; control/dataplane/net: 0/1/11; orchestration: 12.\nSee harness-source/README.md for timestamp definitions, fixed-allocation semantics, and limitations.\nEach trial retains its outcome and logs; the manifest contains the full planned order.\n')
    (out/'binaries').mkdir()
    for n in ['hp','lp','peer']: shutil.copy2(BINS/n,out/'binaries'/n)
    shutil.copy2(HOST,out/'binaries/fluxion')
    (out/'source.patch').write_text(command(['git','diff','--','hyperflux/fluxion/src/dataplane.rs','hyperflux/hyperflux-fluxos/src/thread.rs','hyperflux/hyperflux-guest-apps/examples/api/blocking_time.rs']))
    shutil.copy2(ROOT/'hyperflux/hyperflux-vmm/src/orchestrator.rs',out/'orchestrator-source.rs')
    src=out/'harness-source';shutil.copytree(HERE,src,ignore=shutil.ignore_patterns('target','__pycache__'))
    save(out/'binary-sha256.json',{p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in (out/'binaries').iterdir()})
    (out/'command.txt').write_text(shlex.join(sys.argv)+'\n')
    if a.mode=='sweep':
        if not a.manifest: p.error('--manifest is required for sweep')
        plan=json.loads(a.manifest.read_text());cells=plan['trials']
    else:
        cells=[dict(configuration=a.config,rounds=a.rounds,wait_us=a.wait_us,seconds=a.seconds,trace=not a.no_trace,kernel_trace=a.kernel_trace)]
        plan=dict(mode='smoke',trials=cells)
    for cell in cells:
        if cell['configuration'] not in ['dynamic','fixed2','fixed8']:raise ValueError('unknown allocation configuration')
        if cell['rounds']<1 or cell['seconds']<1 or cell['wait_us']<0:raise ValueError('rounds and seconds must be positive; wait must be nonnegative')
    save(out/'manifest.json',plan)
    failed=0
    for i,c in enumerate(cells):
        result=trial(out/f'{i:04d}-{c["configuration"]}',c['configuration'],c['rounds'],c['wait_us'],c['seconds'],c.get('trace',True),c.get('kernel_trace',False),c.get('repetition'),c.get('telemetry',True))
        print(i,c,result,flush=True);failed+=result['status']!='complete'
        if failed:break
    print(out,flush=True);return bool(failed)
if __name__=='__main__': sys.exit(main())
