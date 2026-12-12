import hashlib,json,math,os,random,statistics,sys,tempfile,threading,time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path
from types import SimpleNamespace
d=Path(__file__).resolve().parent
sys.path.insert(0,str(d.parent/'io-uring-block-layout.lBFK3f'))
from run import bench,config,previous
bins=d.parent/'io-uring-window.sku4gY/bin'
dest=d/'seek-random';dest.mkdir()
payload=[random.Random(7133+i).randbytes(1024*1024) for i in range(64)]
offsets=[random.Random(787+i).sample(range(256),128) for i in range(64)]
checks=[hashlib.sha256(x).hexdigest() for x in payload]
(dest/'input-sha256.json').write_text(json.dumps(checks))
opts=SimpleNamespace(fuse=bins/'fuse',startup_timeout=40)
with (dest/'rows.jsonl').open('w') as rows:
 for rep in range(6):
  arms=[('incumbent',True),('seek',True),('seek',False),('incumbent',False)]
  order=arms[rep%4:]+arms[:rep%4]
  if rep>=4:order.reverse()
  for version,enabled in order:
   opts.fuse=d/f'fuse-{version}'
   group=dest/f'{rep}-{version}-{int(enabled)}';group.mkdir();ports=bench.allocate_ports();conf=group/'cluster.toml'
   conf.write_text(config(ports,enabled,128,'fuse').replace('read_chunk_size = "1MB"','read_chunk_size = "4KB"').replace('write_chunk_size = "1MB"','write_chunk_size = "128KB"').replace('[client]','[client]\nread_pipeline_depth = 4\nwrite_batch_chunks = 4'))
   with ExitStack() as stack:
    state=Path(stack.enter_context(tempfile.TemporaryDirectory(dir=group)))
    m,w=bench.wait_cluster(stack,bins/'server',conf,state,group,ports,40)
    record={};mount,_=stack.enter_context(previous.matrix.mounted(opts,state,group,conf,m,w,record))
    assert previous.matrix.count_rings(w.pid)==2*enabled
    files=[mount/f'random-file-{i}' for i in range(64)]
    for i,f in enumerate(files):f.write_bytes(payload[i])
    for threads in ((16,64) if rep%2==0 else (64,16)):
     out=group/f'c{threads}';out.mkdir()
     before=bench.scrape(out,ports,'before');u0,s0,pid0=bench.cpu_sample(out,w,'start')
     barrier=threading.Barrier(threads+1)
     def reader(k):
      latency=[];barrier.wait()
      for i in range(k,64,threads):
       with files[i].open('rb',buffering=0) as f:
        for pg in offsets[i]:
         off=pg*4096;t=time.monotonic_ns();data=os.pread(f.fileno(),4096,off);latency.append(time.monotonic_ns()-t)
         assert data==payload[i][off:off+4096],(i,off)
      return latency
     with ThreadPoolExecutor(max_workers=threads) as pool:
      fs=[pool.submit(reader,k) for k in range(threads)];start=time.monotonic_ns();barrier.wait();lat=sorted(n for f in fs for n in f.result());dt=(time.monotonic_ns()-start)/1e9
     u1,s1,pid1=bench.cpu_sample(out,w,'end');assert pid0==pid1
     after=bench.scrape(out,ports,'after');rb=bench.ring_deltas(before,after)['read']['delta_bytes'];assert len(lat)==8192
     import re
     def count(prom):
      mo=re.search(r'^read_count (\d+)$',prom,re.M);return int(mo[1]) if mo else 0
     n=count(after)-count(before)
     def readbytes(prom):return int(re.search(r'^read_bytes (\d+)$',prom,re.M)[1])
     wb=readbytes(after)-readbytes(before)
     assert wb==n*4096 and n>=len(lat),(wb,n)
     # Each file opens at its first requested offset. The first request and
     # consecutive pages need no seek header. All other demand reads seek.
     seeks=sum(y!=x+1 for pages in offsets for x,y in zip(pages,pages[1:]))
     assert rb==(n-seeks)*4096*int(enabled),(rb,n,seeks,version,threads)
     if version=='seek':assert len(lat)<=n<=len(lat)+3*(len(lat)-seeks),(n,len(lat),seeks)
     row=dict(version=version,rep=rep,enabled=enabled,threads=threads,operations=len(lat),verified_bytes=len(lat)*4096,worker_read_requests=n,worker_read_bytes=wb,seek_requests=seeks,ring_bytes=rb,wall_s=dt,iops=len(lat)/dt,p95_us=lat[math.ceil(.95*len(lat))-1]/1000,p99_us=lat[math.ceil(.99*len(lat))-1]/1000,worker_cpu_ms_gib=(u1+s1-u0-s0)/os.sysconf('SC_CLK_TCK')*1000/(len(lat)*4096/2**30))
     print(json.dumps(row),file=rows,flush=True);print(rep,version,enabled,threads,round(row['iops']),n,rb,flush=True)
