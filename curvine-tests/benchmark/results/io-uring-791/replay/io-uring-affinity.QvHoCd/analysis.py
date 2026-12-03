import sys,json,statistics as s,re
from pathlib import Path
d=Path(__file__).resolve().parent
def stats(exp,a,b,cell,op):
 rows=list(map(json.loads,(d/exp/'rows.jsonl').open()))
 def by(arm):return {r['rep']:r for r in rows if r['arm']==arm and r['cell']==cell and r['rep']>0}
 aa,bb=by(a),by(b); ids=sorted(aa.keys()&bb.keys()); assert ids
 def obs(row,metric):
  if metric=='cpu':return 1000*(row['worker_cpu']['user_sec']+row['worker_cpu']['system_sec'])/(sum(i['bytes'] for i in row['results'])/2**30)
  if metric=='total':
   results=row['results']
   return sum(i['bytes'] for i in results) / 2**20 / (sum(i['elapsed_ms'] for i in results)/1000)
  if metric=='migration':return row['ring_thread_migrations']
  return next(x[metric] for x in row['results'] if x['op']==op+'_big')
 out={}
 for k in ['total','value','latency_p95_ms','latency_p99_ms','cpu','migration']:
  x=[obs(aa[i],k) for i in ids];y=[obs(bb[i],k) for i in ids]
  out[k]=dict(candidate=s.median(x),control=s.median(y),pct=(s.median(i/j for i,j in zip(x,y))-1)*100 if min(y)>0 else None,wins=sum(i>j for i,j in zip(x,y)),n=len(x))
 return out
def summarize(exp,a,b,cells,op):
 for c in cells.split(','):
  z=stats(exp,a,b,c,op)
  print(exp,c,op,*[round(z[k]['pct'],1) for k in ('value','latency_p95_ms','latency_p99_ms','cpu')],round(z['value']['candidate']),round(z['value']['control']),z['value']['wins'],z['value']['n'])
if __name__=='__main__':summarize(*sys.argv[1:])
