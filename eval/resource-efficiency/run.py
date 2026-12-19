#!/usr/bin/env python3
"""Run isolated Packet trials. Never configures the host or installs software.

Same-host (default): HP, LP and the peer are VMs on one Fluxion and talk
through its internal switch. Two-host (--testbed or HF_TESTBED naming an
eval/common/testbeds profile): Fluxion drives the profile's mlx5 port and the
peer is `peer-host` on the client, whose stamps arrive in the server's TSC
domain (see peer-host/src/main.rs and eval/common/testbeds/README.md)."""
import argparse, datetime, fcntl, hashlib, json, os, pathlib, random, shlex, shutil, signal, socket, subprocess, sys, time
ROOT=pathlib.Path(__file__).resolve().parents[2]
HERE=pathlib.Path(__file__).resolve().parent
HOST=ROOT/'hyperflux/target/release/fluxion'
BINS=HERE/'guest/target/x86_64-unknown-none/release'
KFLUX_MODULE=ROOT/'hyperflux/kflux/kflux.ko'
TESTBED_SH=ROOT/'scripts/testbed.sh'
PEER_HOST=HERE/'peer-host/target/release/peer-host'
CLOCK_BIN=ROOT/'eval/common/tsc-sync/target/release/tsc-sync'
HP_ADDR='10.77.0.2'
# Two-host state, set by main(): the resolved profile (testbed_query), the
# client path of the pushed peer binary, and the server CPUs that are SMT
# siblings of the workload pool (checked idle after each trial).
TESTBED=None
SIBLING_CPUS=[]
# Server CPU layout in harness numbers. A testbed profile with TESTBED_SERVER_CPUS
# renumbers it (scripts/testbed.sh); main() sets CORES to the result. The
# helper CPU runs the guest peer on one host and stays idle on two.
LAYOUT=dict(control=0,dataplane=1,workload=list(range(2,10)),helper=10,net=11,orchestrator=12)
CORES=LAYOUT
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

def testbed_call(name,fn,*args):
    """Run a scripts/testbed.sh function under testbed `name`; return stdout."""
    return subprocess.run(['bash','-c','source "$0"; testbed_load; "$@"',str(TESTBED_SH),fn,*args],cwd=ROOT,
        env=dict(os.environ,HF_TESTBED=name),check=True,stdout=subprocess.PIPE,text=True).stdout

def load_testbed(name):
    if name=='same-host': return None
    q=dict(line.split('=',1) for line in testbed_call(name,'testbed_query').splitlines() if '=' in line)
    if q.get('topology')!='two-host': return None
    q['name']=name
    return q

def vm_names(): return ['hp','lp'] if TESTBED else ['hp','lp','peer']

def cpu_times():
    return {line.split()[0]:list(map(int,line.split()[1:])) for line in pathlib.Path('/proc/stat').read_text().splitlines() if line.startswith('cpu') and line[3:4].isdigit()}

def preflight():
    pool=CORES['workload']; seen=set()
    allowed=os.sched_getaffinity(0)
    try:
        for c in layout_cpus(): os.sched_setaffinity(0,{c})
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
        workload_cores=CORES['workload'],helper_core=CORES['helper'],orchestrator_core=CORES['orchestrator'],
        control_core=CORES['control'],dataplane_core=CORES['dataplane'],net_core=CORES['net'],
        policy=POLICY,guest_memory_mb={'hp':1024,'lp':256,'peer':1024},
        testbed=TESTBED and {k:v for k,v in TESTBED.items() if k!='peer_remote'},
        peer_host_sha256=TESTBED and hashlib.sha256(PEER_HOST.read_bytes()).hexdigest())

def start_host_peer(out,rounds,wait,seconds,trace):
    """Two-host: start the clock responder here and peer-host on the client."""
    clock_cmd=[str(CLOCK_BIN),'serve','--bind',TESTBED['TESTBED_CLOCK_BIND']]
    if TESTBED['TESTBED_CLOCK_CORE']: clock_cmd=['taskset','-c',TESTBED['TESTBED_CLOCK_CORE']]+clock_cmd
    clock=subprocess.Popen(clock_cmd,stdout=subprocess.DEVNULL,stderr=open(out/'tsc-sync.log','w'))
    time.sleep(.2)
    if clock.poll() is not None: raise RuntimeError('tsc-sync serve failed; see tsc-sync.log')
    hz=load(out/'info-start.json')['host_tsc_freq_hz']
    peer=['taskset','-c',TESTBED['peer_core'],TESTBED['peer_remote'],'--hp',f'{HP_ADDR}:9400','--rounds',str(rounds),
          '--wait-us',str(wait),'--seconds',str(seconds),'--warmup-seconds','3','--trace',str(int(trace)),
          '--clock',TESTBED['TESTBED_CLOCK_BIND'],'--server-tsc-hz',str(hz),
          '--max-error-ns',str(int(TESTBED['TESTBED_CLOCK_MAX_ERROR_US'])*1000)]
    save(out/'peer-command.json',peer)
    proc=subprocess.Popen(['ssh','-n','-o','BatchMode=yes',TESTBED['TESTBED_CLIENT_SSH'],'exec '+shlex.join(peer)],
        stdout=open(out/'peer-host.stdout','w'),stderr=open(out/'peer-host.stderr.log','w'))
    return clock,proc

def finish_host_peer(out,proc):
    """Split peer-host output into peer.log (the guest peer's format) and peer-clock.json."""
    text=(out/'peer-host.stdout').read_text()
    clock=[l[6:] for l in text.splitlines() if l.startswith('CLOCK,')]
    if clock: (out/'peer-clock.json').write_text(json.dumps(json.loads(clock[-1]),indent=2)+'\n')
    (out/'peer.log').write_text(''.join(l+'\n' for l in text.splitlines() if not l.startswith('CLOCK,')))
    (out/'peer-host.stdout').unlink()
    if proc.returncode==3: raise RuntimeError('client clock error bound exceeded; see peer-clock.json')
    if proc.returncode or 'PEER_DONE' not in text: raise RuntimeError(f'peer-host exited {proc.returncode}; see peer-host.stderr.log')

def load(path): return json.loads(path.read_text())

def trial(out, cfg, rounds, wait, seconds, trace, kernel_trace=False, repetition=None, telemetry=True):
    out.mkdir(parents=True,exist_ok=False)
    sock_dir=pathlib.Path('/tmp')/f'hf-resource-{os.getpid()}-{out.name}'
    sock_dir.mkdir(mode=0o700)
    sock=sock_dir/'fluxion.sock'
    W=CORES['workload']
    argv=[str(out.parent/'binaries/fluxion'),'--control-core',str(CORES['control']),'--dataplane-core',str(CORES['dataplane']),
          '--net-core',str(CORES['net']),'--allowed-cores',cpus(W+[CORES['helper']]),'--socket',str(sock),'--actuation-backend','kflux','--telemetry-output',str(out/'allocation.jsonl')]
    if not telemetry: argv=argv[:-2]
    env=os.environ.copy();env.update(POLICY);env['HF_DISABLE_WARM_POOL']='1';env['HF_EXPERIMENT_EMPTY_CORE_SET']='1'
    passed=[*POLICY,'HF_DISABLE_WARM_POOL','HF_EXPERIMENT_EMPTY_CORE_SET']
    if TESTBED:
        argv+=TESTBED['fluxion_net_args']
        env['LD_LIBRARY_PATH']=TESTBED['dpdk_lib_dir']; passed.append('LD_LIBRARY_PATH')
    save(out/'scenario.json',dict(configuration=cfg,cores=CORES,rounds=rounds,wait_us=wait,seconds=seconds,trace=trace,kernel_trace=kernel_trace,repetition=repetition,telemetry=telemetry,backend='kflux',command=argv,
        peer='host' if TESTBED else 'vm'))
    logs=open(out/'daemon.log','w'); proc=None; samples=[]; perf=None; peer_proc=None; clock_proc=None
    outcome=dict(status='failed',errors=[]); cpu_start=cpu_times()
    try:
        launch=['sudo','-n','env']+[f'{key}={env[key]}' for key in passed]+argv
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
        create('hp',cpus(W[:2]) if cfg=='fixed2' else cpus(W),'latency_critical',2)
        if not TESTBED: create('peer',str(CORES['helper']),'latency_critical',3,1)
        create('lp',cpus(W[2:]) if cfg=='fixed2' else cpus(W),'best_effort',4)
        boot('hp',{})
        lp_seconds=seconds+12
        boot('lp',{'LP_SECONDS':lp_seconds,'TRACE':int(trace)},[dict(label='data',host_path=str(ROOT/'eval/tpch/dataset/sf-0.1'))])
        time.sleep(3)
        if cfg=='fixed8':
            save(out/'zero-partition.json',rpc(sock,'set_core_set',vm='lp',allowed_cores='none'))
        if TESTBED:
            clock_proc,peer_proc=start_host_peer(out,rounds,wait,seconds,trace)
        else:
            boot('peer',dict(ROUNDS=rounds,WAIT_US=wait,SECONDS=seconds,WARMUP_SECONDS=3,TRACE=int(trace)))
        for name in vm_names():
            save(out/f'{name}-clocks.json',rpc(sock,'bench_metrics',vm=name))
        save(out/'clock-start.json',json.loads(command([str(HERE/'clock/target/release/resource-efficiency-clock')])))
        # Peer has a three-second warm-up. Start the one-second KVM trace
        # after that interval so it overlaps measured worker records.
        trace_start=time.monotonic()+3.5
        done=False; deadline=time.monotonic()+seconds+30
        while time.monotonic()<deadline:
            if kernel_trace and perf is None and time.monotonic()>=trace_start:
                perf_log=open(out/'perf.log','w')
                perf=subprocess.Popen(['sudo','-n','perf','record','-a','-C',cpus(W+[CORES['helper']]),'--clockid','monotonic_raw',
                    '-m','1024','-e','kvm:kvm_entry','-e','kvm:kvm_exit','-o',str(out/'perf.data'),'--','sleep','1.0'],stdout=perf_log,stderr=perf_log)
            samples.append(dict(monotonic_ns=time.monotonic_ns(),metrics=rpc(sock,'metrics')))
            if TESTBED:
                if peer_proc.poll() is not None:
                    finish_host_peer(out,peer_proc); done=True; break
            else:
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
        if cfg=='fixed8': rpc(sock,'set_core_set',vm='lp',allowed_cores=cpus(W))
        if True:
            deadline=time.monotonic()+30
            while time.monotonic()<deadline:
                lp=rpc(sock,'serial_output',vm='lp')['output']
                if 'LP_DONE' in lp: break
                time.sleep(.25)
            else: raise TimeoutError('LP completion')
        for name in vm_names():
            (out/f'{name}.log').write_text(rpc(sock,'serial_output',vm=name)['output'])
            save(out/f'{name}-clocks.json',rpc(sock,'bench_metrics',vm=name))
        save(out/'info-end.json',rpc(sock,'info'))
        outcome['status']='complete'
    except BaseException as e:
        outcome['errors'].append(repr(e))
        if sock.exists():
            for name in vm_names():
                try: (out/f'{name}.log').write_text(rpc(sock,'serial_output',vm=name)['output'])
                except Exception: pass
        if not isinstance(e,Exception): raise
    finally:
        save(out/'samples.json',samples)
        for p in (peer_proc,clock_proc):
            if p and p.poll() is None:
                p.terminate()
                try: p.wait(timeout=5)
                except subprocess.TimeoutExpired: p.kill(); p.wait()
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
        for c in SIBLING_CPUS:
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
    global BINS,HOST,SIBLING_CPUS,TESTBED,CORES
    p=argparse.ArgumentParser();p.add_argument('--mode',choices=['smoke','sweep'],default='smoke');p.add_argument('--out',type=pathlib.Path)
    p.add_argument('--host-binary',type=pathlib.Path);p.add_argument('--guest-binaries',type=pathlib.Path);p.add_argument('--manifest',type=pathlib.Path);p.add_argument('--rounds',type=int,default=10000);p.add_argument('--wait-us',type=int,default=1000)
    p.add_argument('--seconds',type=int,default=2);p.add_argument('--config',choices=['dynamic','fixed2','fixed8'],default='dynamic');p.add_argument('--no-trace',action='store_true');p.add_argument('--kernel-trace',action='store_true')
    p.add_argument('--testbed',default=os.environ.get('HF_TESTBED','same-host'),help='same-host, or an eval/common/testbeds profile name or path')
    p.add_argument('--peer-core',help='two-host: client CPU for peer-host (default: first client core)')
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
    TESTBED=load_testbed(a.testbed)
    CORES=server_cores(TESTBED)
    topology=preflight()
    SIBLING_CPUS=sorted({int(x) for c,ls in topology.items() for x in cpulist(ls) if int(x)!=c})
    if TESTBED:
        testbed_call(a.testbed,'testbed_preflight_fluxion','10.77.0.1/24',HP_ADDR)
        for path,build in [(PEER_HOST,'eval/resource-efficiency/peer-host'),(CLOCK_BIN,'eval/common/tsc-sync')]:
            if not path.is_file(): raise SystemExit(f'missing {path}; build it: cargo build --release --manifest-path {build}/Cargo.toml')
        if '--dpdk-pci-addr' not in subprocess.run([str(HOST),'--help'],stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True).stdout:
            raise SystemExit(f'{HOST} lacks the DPDK PCI backend; build it with: just build-fluxion-dpdk-mlx5')
        TESTBED['dpdk_lib_dir']=testbed_call(a.testbed,'testbed_dpdk_lib_dir').strip()
        TESTBED['fluxion_net_args']=testbed_call(a.testbed,'testbed_fluxion_net_args','unused').split()
        TESTBED['peer_core']=a.peer_core or cpulist(TESTBED['TESTBED_CLIENT_CORES'])[0]
    os.sched_setaffinity(0,{CORES['orchestrator']})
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

def cpulist(spec):
    out=[]
    for part in spec.split(','):
        lo,_,hi=part.partition('-'); out+=[str(c) for c in range(int(lo),int(hi or lo)+1)]
    return out

def cpus(cs): return ','.join(map(str,cs))

def server_cores(testbed):
    """LAYOUT on the server CPUs its numbers stand for (scripts/testbed.sh)."""
    if not testbed: return LAYOUT
    used=layout_cpus(LAYOUT)
    order=dict(zip(used,map(int,testbed_call(testbed['name'],'testbed_server_cpus',cpus(used)).split(','))))
    return {k:[order[c] for c in v] if isinstance(v,list) else order[v] for k,v in LAYOUT.items()}

def layout_cpus(layout=None):
    layout=layout or CORES
    return sorted({c for v in layout.values() for c in (v if isinstance(v,list) else [v])})

def push_peer(out):
    """Copy the run's peer-host binary to client-local storage, as binaries/ is here."""
    remote=f'/tmp/hf-resource-peer-{os.getpid()}-{out.name}'
    with open(out/'binaries/peer-host','rb') as f:
        subprocess.run(['ssh','-o','BatchMode=yes',TESTBED['TESTBED_CLIENT_SSH'],f'umask 077 && cat > {remote} && chmod 700 {remote}'],stdin=f,check=True)
    TESTBED['peer_remote']=remote

def run_locked(a,out,stamp,topology,storage):
    out.mkdir(parents=True,exist_ok=False)
    meta=dict(metadata(storage),sibling_map=topology)
    save(out/'metadata.json',meta)
    env_meta=dict(EXP_NAME='resource-efficiency',ACTUATION_MODE='kflux',DATE_UTC=stamp.strftime('%Y-%m-%d'),TIME_UTC=stamp.strftime('%H%M%S'),HOSTNAME=meta['host'],KERNEL_RELEASE=command(['uname','-r']),GIT_COMMIT=meta['commit'],GIT_DIRTY=str(bool(meta['dirty'])).lower(),RUN_DIR=str(out),WORKTREE=str(ROOT))
    (out/'metadata.env').write_text(''.join(k+'='+shlex.quote(v)+'\n' for k,v in env_meta.items()))
    (out/'notes.md').write_text(f'ServerlessBench-inspired within-invocation experiment.\n\nEight workload cores: {cpus(CORES["workload"])}; helper: {CORES["helper"]}; control/dataplane/net: {CORES["control"]}/{CORES["dataplane"]}/{CORES["net"]}; orchestration: {CORES["orchestrator"]}.\nSee harness-source/README.md for timestamp definitions, fixed-allocation semantics, and limitations.\nEach trial retains its outcome and logs; the manifest contains the full planned order.\n')
    (out/'binaries').mkdir()
    for n in ['hp','lp','peer']: shutil.copy2(BINS/n,out/'binaries'/n)
    shutil.copy2(HOST,out/'binaries/fluxion')
    if TESTBED:
        shutil.copy2(PEER_HOST,out/'binaries/peer-host')
        with open(out/'notes.md','a') as f:
            f.write(f"\nTwo-host testbed {TESTBED['name']}: the peer is peer-host on {TESTBED['TESTBED_CLIENT_SSH']} CPU {TESTBED['peer_core']}, over {TESTBED['TESTBED_SERVER_DPDK_PCI']}; server CPU {CORES['helper']} is unused. Peer stamps are mapped to this host's TSC (peer-clock.json).\n")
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
    try:
        if TESTBED: push_peer(out)
        return run_cells(out,cells)
    finally:
        if TESTBED and TESTBED.get('peer_remote'):
            subprocess.run(['ssh','-n','-o','BatchMode=yes',TESTBED['TESTBED_CLIENT_SSH'],'rm','-f',TESTBED['peer_remote']])

def run_cells(out,cells):
    failed=0
    for i,c in enumerate(cells):
        result=trial(out/f'{i:04d}-{c["configuration"]}',c['configuration'],c['rounds'],c['wait_us'],c['seconds'],c.get('trace',True),c.get('kernel_trace',False),c.get('repetition'),c.get('telemetry',True))
        print(i,c,result,flush=True);failed+=result['status']!='complete'
        if failed:break
    print(out,flush=True);return bool(failed)
if __name__=='__main__': sys.exit(main())
