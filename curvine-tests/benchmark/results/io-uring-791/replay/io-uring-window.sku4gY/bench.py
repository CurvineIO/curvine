import sys, tempfile, json, time, argparse, random, os, hashlib
from contextlib import ExitStack
from pathlib import Path
from types import SimpleNamespace
here=Path(__file__).resolve().parent
sys.path.insert(0,str(next(here.parent.glob('io-uring-block-layout.*'))))
from run import SERVER, CLI, FUSE, bench, previous, config, finalize_count
# Use disjoint file names for each workload even when several mounts share a cluster.
import ast
matrix_source=Path(previous.matrix.__file__).read_text()
fn=next(x for x in ast.parse(matrix_source).body if isinstance(x,ast.FunctionDef) and x.name=='run_benchmark')
fuse_bench=ast.get_source_segment(matrix_source,fn).replace('__e2e_bench__', '{bench.CV_PATH.rsplit(chr(47), 1)[-1]}')
exec(fuse_bench,vars(previous.matrix))
new=here/'bin'
args=argparse.ArgumentParser()
args.add_argument('name')
args.add_argument('reps',type=int)
args.add_argument('arms',help='server:enabled:writeKB:depth, comma-separated; server new or old')
args.add_argument('cells',help='SDK/FUSE=s/f, single/mixed=q/m, followed by client count')
args.add_argument('--block',type=int,default=4)
args.add_argument('--files',type=int,default=64)
args=args.parse_args()
dest=here/args.name; dest.mkdir()
arms=args.arms.split(',')
bs=args.block
cli=new/'cv'
fuse=new/'fuse'
cells=args.cells.split(',')
bins={str(p):hashlib.sha256(p.read_bytes()).hexdigest() for p in [SERVER,new/'server',cli,fuse,here/'sdk-pipeline',here/'fuse-pipeline',here/'bin/server-small-frames'] if p.exists()}
(dest/'manifest.json').write_text(json.dumps(dict(args=vars(args),bins=bins,kernel=os.uname().release),indent=2))
with (dest/'rows.jsonl').open('w') as rows:
 for rep in range(args.reps+1):
  arm_order=arms[rep%len(arms):]+arms[:rep%len(arms)]
  if (rep//len(arms))%2:arm_order.reverse()
  for arm in arm_order:
   ver,enabled,kb,depth=arm.split(':'); enabled=int(enabled); depth=int(depth)
   pipeline = ver=='pipe'
   cli=(here/'sdk-pipeline') if pipeline else new/'cv'
   fuse=(here/'fuse-pipeline') if pipeline else new/'fuse'
   knob='write_pipeline_depth' if pipeline else 'write_batch_chunks'
   server={'old':SERVER,'abl':new/'server-small-frames'}.get(ver,new/'server')
   cluster=dest/f'{rep}-{arm}';cluster.mkdir();ports=bench.allocate_ports()
   cnf=cluster/'cluster.toml'
   raw=config(ports,bool(enabled),bs,'fuse').replace('write_chunk_size = "1MB"',f'write_chunk_size = "{kb}KB"')
   cnf.write_text(raw)
   with ExitStack() as stack:
    state=Path(stack.enter_context(tempfile.TemporaryDirectory(prefix='state-',dir=cluster)))
    m,w=bench.wait_cluster(stack,server,cnf,state,cluster,ports,40)
    conf=cluster/'client.toml';conf.write_text(raw.replace('[client]','[client]\n'+knob+' = '+str(depth)))
    order=cells.copy();random.Random(600+rep).shuffle(order)
    for c in order:
     mode='client' if c[0]=='s' else 'fuse'; work='throughput' if c[1]=='q' else 'mixed_throughput'; threads=int(c[2:])
     path=cluster/c;path.mkdir(); bench.CV_PATH='cv://default/__window_'+c+'__'
     opts=SimpleNamespace(cli=cli,fuse=fuse,expected_rings=2,worker_env={},files=args.files,file_mib=4,mixed_mib=384,mixed_seconds=30,timeout=90,mode=mode)
     before=bench.scrape(path,ports,'initial')
     r={'requested':'io_uring' if enabled else 'local_file'}
     previous.run_benchmark(opts,state,path,conf,ports,work,threads,m,w,before,r)
     if mode=='fuse': (state/'mount').rmdir()
     for item in r['results']:
      op=item['op'].removesuffix('_big');assert item['errors']==0 and r['ring_bytes'][op]['delta_bytes']==enabled*item['bytes'],r
     assert r['worker_active_ring_fds']==r['worker_ring_fds']==enabled*2
     start=next(path/n for n in ('before.prom','mounted.prom','initial.prom') if (path/n).exists())
     blocks=finalize_count(path/'after.prom')-finalize_count(start)
     write=next(i for i in r['results'] if i['op']=='write_big');assert write['bytes']==write['files']*4*2**20 and blocks==write['files']*((4+bs-1)//bs), (blocks,write)
     import re
     def writes(f):return sum(map(int,re.findall(r'^write_count\{[^}]*\}\s+(\d+)$',f.read_text(),re.M)))
     r.update(cell=c,arm=arm,rep=rep,write_frames=writes(path/'after.prom')-writes(start))
     print(json.dumps(r),file=rows,flush=True);print(rep,arm,c,round(write['value']),r['write_frames'],flush=True)
