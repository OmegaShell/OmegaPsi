import sqlite3,json,time,hashlib,datetime,os,re,sys,collections
import httpx
from pathlib import Path
ROOT=Path(__file__).parent
DB=ROOT/'screening.sqlite'
def now():return datetime.datetime.now(datetime.timezone.utc).isoformat()
def conn():
 c=sqlite3.connect(DB,timeout=20);c.row_factory=sqlite3.Row;c.execute('PRAGMA journal_mode=WAL');c.execute('PRAGMA busy_timeout=20000')
 c.executescript("""CREATE TABLE IF NOT EXISTS jobs(id TEXT PRIMARY KEY, selector TEXT NOT NULL, hash TEXT, status TEXT NOT NULL, manifest TEXT, next_offset INTEGER DEFAULT 0, created TEXT, updated TEXT, error TEXT, retries INTEGER DEFAULT 0, last_request REAL DEFAULT 0);
 CREATE UNIQUE INDEX IF NOT EXISTS jobs_hash ON jobs(hash);
 CREATE TABLE IF NOT EXISTS txs(job TEXT, position INTEGER, txid TEXT, evidence TEXT, PRIMARY KEY(job,position), UNIQUE(job,txid));""");return c
def selector(s):
 s=str(s).strip().lower()
 if s=='latest' or re.fullmatch(r'[0-9]{1,9}|[a-f0-9]{64}',s):return s
 raise ValueError('Expected latest, block height or block hash')
def enqueue(s):
 s=selector(s)
 with conn() as c:
  r=c.execute("SELECT id FROM jobs WHERE (selector=? AND selector!='latest') OR hash=? OR (selector='latest' AND ?='latest' AND status IN ('queued','running'))",(s,s,s)).fetchone()
  if r:
   c.execute("UPDATE jobs SET status='queued',error=NULL,updated=? WHERE id=? AND status='paused'",(now(),r['id']))
   return r['id']
  if c.execute("SELECT COUNT(*) FROM jobs WHERE status IN ('queued','running')").fetchone()[0]>=3:raise ValueError('Screening queue full')
  if c.execute('SELECT COUNT(*) FROM jobs').fetchone()[0]>=10:raise ValueError('Screening retention limit; administrator must archive completed jobs')
  j=hashlib.sha256((s+now()).encode()).hexdigest()[:24]
  c.execute("INSERT INTO jobs(id,selector,status,created,updated) VALUES(?,?,'queued',?,?)",(j,s,now(),now()))
 return j
def pi(method,params,internal=True):
 url='http://127.0.0.1:18678/'+('internal/bitcoin' if internal else 'main/native/bitcoin')
 with httpx.Client(timeout=35,trust_env=False) as c:
  d=c.post(url,json={'jsonrpc':'2.0','id':1,'method':method,'params':params}).json()
 if 'error' in d:raise RuntimeError(d['error']['message'])
 return d['result']
def merkle(ids):
 xs=[bytes.fromhex(x)[::-1] for x in ids]
 while len(xs)>1:
  if len(xs)%2:xs.append(xs[-1])
  xs=[hashlib.sha256(hashlib.sha256(xs[i]+xs[i+1]).digest()).digest() for i in range(0,len(xs),2)]
 return xs[0][::-1].hex()
def run():
 while True:
  with conn() as c:r=c.execute("SELECT * FROM jobs WHERE status IN ('queued','running') ORDER BY created LIMIT 1").fetchone()
  if not r:time.sleep(3);continue
  j=r['id']
  try:
   with conn() as c:c.execute("UPDATE jobs SET status='running',updated=? WHERE id=?",(now(),j))
   if not r['manifest']:
    m=pi('getBlockManifest',[r['selector']]);ids=m['transaction_ids']
    if not ids or len(ids)!=m['transaction_count'] or merkle(ids)!=m['merkle_root']:raise RuntimeError('Manifest Merkle verification failed')
    with conn() as c:
     duplicate=c.execute('SELECT id FROM jobs WHERE hash=? AND id<>?',(m['block_hash'],j)).fetchone()
     if duplicate:
      c.execute("UPDATE jobs SET status='duplicate',error=?,updated=? WHERE id=?",(duplicate['id'],now(),j));continue
     c.execute("UPDATE jobs SET hash=?,manifest=?,updated=?,error=NULL,retries=0,last_request=? WHERE id=?",(m['block_hash'],json.dumps(m,separators=(',',':')),now(),time.time(),j))
    print('manifest verified',j,m['block_number'],len(ids),flush=True);continue
   m=json.loads(r['manifest']);off=r['next_offset'];ids=m['transaction_ids'];h=m['block_hash']
   if off==len(ids):
    with conn() as c:c.execute("UPDATE jobs SET status='complete',updated=?,error=NULL WHERE id=?",(now(),j))
    print('complete',j,off,flush=True);continue
   time.sleep(max(0,7.5-(time.time()-r['last_request'])))
   with conn() as c:c.execute('UPDATE jobs SET last_request=? WHERE id=?',(time.time(),j))
   p=pi('getBlockTransactionPage',[h,off]);rows=p['transactions']
   if p['block_hash']!=h or p['start_index']!=off or [x['txid'] for x in rows]!=ids[off:off+25]:raise RuntimeError('Transaction page membership mismatch')
   for row in rows:row['raw_source']=p.get('source');row['observed_at']=p.get('observed_at')
   with conn() as c:
    c.executemany('INSERT INTO txs(job,position,txid,evidence) VALUES(?,?,?,?)',[(j,off+i,x['txid'],json.dumps(x,separators=(',',':'))) for i,x in enumerate(rows)])
    c.execute("UPDATE jobs SET next_offset=?,updated=?,error=NULL,retries=0 WHERE id=?",(off+len(rows),now(),j))
   print('page',j,off+len(rows),'/',len(ids),flush=True)
  except Exception as e:
   retries=r['retries']+1
   with conn() as c:c.execute("UPDATE jobs SET retries=?,error=?,updated=? WHERE id=?",(retries,str(e)[:400],now(),j))
   print('retry',j,retries,str(e)[:240],flush=True);time.sleep(min(120,15*2**min(retries-1,3)))
if __name__=='__main__':
 if sys.argv[1]=='enqueue':print(enqueue(sys.argv[2]))
 elif sys.argv[1]=='run':run()
