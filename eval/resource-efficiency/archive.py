#!/usr/bin/env python3
"""Copy a completed local run to a new NFS path and verify every copied byte."""
import argparse,hashlib,json,pathlib,shutil,subprocess

def mount(path):
    return json.loads(subprocess.check_output(['findmnt','--target',str(path),'--json','--output','TARGET,SOURCE,FSTYPE,OPTIONS'],text=True))['filesystems'][0]

def digest(path):
    h=hashlib.sha256()
    with path.open('rb') as f:
        for block in iter(lambda:f.read(1024*1024),b''):h.update(block)
    return h.hexdigest()

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('source',type=pathlib.Path);p.add_argument('destination',type=pathlib.Path)
    p.add_argument('--allow-incomplete',action='store_true',help='archive retained failed/aborted attempts')
    a=p.parse_args();src=a.source.resolve();dst=a.destination.absolute()
    if not (src/'manifest.json').is_file():p.error('source lacks a saved manifest')
    validation=json.loads((src/'validation.json').read_text()) if (src/'validation.json').is_file() else None
    if not a.allow_incomplete and (validation is None or not validation.get('accepted')):p.error('source lacks accepted validation')
    if dst.exists():p.error('destination already exists; refusing overwrite')
    dst.parent.mkdir(parents=True,exist_ok=True)
    if mount(src)['fstype'].startswith(('nfs','cifs','smb')):p.error('source must be on local storage')
    if not mount(dst.parent)['fstype'].startswith('nfs'):p.error('destination parent must be on NFS')
    files=[f for f in src.rglob('*') if f.is_file()]
    if any(f.is_symlink() for f in src.rglob('*')):p.error('archive does not accept symlinks')
    before={str(f.relative_to(src)):digest(f) for f in files}
    shutil.copytree(src,dst,copy_function=shutil.copy2)
    after={str(f.relative_to(dst)):digest(f) for f in dst.rglob('*') if f.is_file()}
    if before!=after:raise RuntimeError('archive SHA-256 verification failed; preserve both copies for inspection')
    result=dict(source=str(src),destination=str(dst),source_mount=mount(src),destination_mount=mount(dst),validation_accepted=bool(validation and validation.get('accepted')),files=len(before),bytes=sum(f.stat().st_size for f in files),verified=True,sha256=before)
    (dst/'archive-verification.json').write_text(json.dumps(result,indent=2)+'\n')
    print(dst,'verified',len(before),'files',result['bytes'],'bytes')

if __name__=='__main__':main()
