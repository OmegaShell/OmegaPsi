"""Independent, read-only query gateway over existing Psi publication control and ClickHouse.
No database creation, migrations, indexer, administrator credentials, write operations or risk score.
Requires dedicated least-privilege accounts and explicit deployment approval.
"""
from __future__ import annotations
import json, os, re, threading, time, uuid, urllib.parse, urllib.request, urllib.error
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from dataclasses import dataclass
from decimal import Decimal
from typing import Any
import psycopg
from psycopg.rows import dict_row
CHAIN=728126428; ASSET=1; MAX_SPAN=5000; MAX_BATCHES=128; MAX_RESULT=100; SLOTS=threading.BoundedSemaphore(3)
HASH=re.compile(r'^(?:0x)?[0-9a-fA-F]{64}$'); ADDRESS=re.compile(r'^T[1-9A-HJ-NP-Za-km-z]{33}$')
class Unavailable(Exception):pass
class NotCovered(Exception):pass
class Conflict(Exception):pass

def tx_hash(s):
 if not HASH.fullmatch(s):raise ValueError('invalid transaction hash')
 return s.removeprefix('0x').lower()
def valid_range(a,b):
 a=int(a);b=int(b)
 if not (0<=a<=b and b-a+1<=MAX_SPAN):raise ValueError('range must be 1..5000 blocks')
 return a,b

def coverage(intervals,a,b):
 intervals=sorted((max(a,int(x['start'])),min(b,int(x['end']))) for x in intervals if int(x['end'])>=a and int(x['start'])<=b)
 merged=[]
 for lo,hi in intervals:
  if merged and lo<=merged[-1][1]+1:merged[-1][1]=max(merged[-1][1],hi)
  else:merged.append([lo,hi])
 return {'requested':[a,b],'published_ranges':merged,'complete_for_requested_range':merged==[[a,b]]}

def unique_transfers(rows):
 result={}
 for row in rows:
  key=(int(row['position']),row['tx_id'],row['event_path']);new={k:row[k] for k in ('position','tx_id','event_path','from_id','to_id','amount_raw','decimals','block_hash','block_time')}
  if key in result and result[key]!=new:raise Conflict('conflicting published events')
  result[key]=new
 return list(result.values())

def as_uuids(rows):
 return ','.join("'"+str(uuid.UUID(str(x['batch_id'])))+"'" for x in rows)
@dataclass
class DB:
 def pg(self,sql,params=()):
  with psycopg.connect(os.environ['PSI_PG_DSN'],connect_timeout=3,application_name='omega-psi-readonly',options='-c default_transaction_read_only=on -c statement_timeout=5000',row_factory=dict_row) as conn:
   with conn.cursor() as cur:
    cur.execute("SELECT rolsuper, current_setting('transaction_read_only') AS ro FROM pg_roles WHERE rolname=current_user")
    info=cur.fetchone()
    if not info or info['rolsuper'] or info['ro']!='on':raise Unavailable('dedicated read-only PostgreSQL identity required')
    cur.execute(sql,params)
    return cur.fetchall()
 def ch(self,sql,params=None):
  q={'readonly':'1','max_execution_time':'5','max_threads':'1','max_rows_to_read':'1000000','max_bytes_to_read':'150000000','max_result_rows':'1001','max_result_bytes':'2000000','result_overflow_mode':'throw'}
  q.update({f'param_{k}':str(v) for k,v in (params or {}).items()})
  url=os.environ.get('PSI_CH_URL','http://127.0.0.1:28123/')+'?'+urllib.parse.urlencode(q)
  req=urllib.request.Request(url,data=(sql+' FORMAT JSONEachRow').encode(),headers={'X-ClickHouse-User':os.environ['PSI_CH_USER'],'X-ClickHouse-Key':os.environ['PSI_CH_PASSWORD'],'Content-Type':'text/plain'})
  try:
   with urllib.request.urlopen(req,timeout=8) as r: data=r.read(2000001)
  except (OSError,urllib.error.URLError):raise Unavailable('index query unavailable or limited') from None
  if len(data)>2000000:raise Unavailable('result exceeded resource bound')
  return [json.loads(x) for x in data.splitlines() if x.strip()]
 def batches(self,a,b):
  rows=self.pg('SELECT batch_id,lower(positions) AS start,upper(positions)-1 AS end FROM omega_psi_v4.published_batches WHERE chain_id=%s AND asset_scope=%s AND stream_kind=%s AND positions && int8range(%s,%s,\'[)\') ORDER BY lower(positions) LIMIT %s',(CHAIN,ASSET,'transfers',a,b+1,MAX_BATCHES+1))
  if len(rows)>MAX_BATCHES:raise Unavailable('too many publication batches; narrow block range')
  return rows
 def check_batch(self,batch_id,pos):
  return self.pg('SELECT batch_id,lower(positions) AS start,upper(positions)-1 AS end FROM omega_psi_v4.published_batches WHERE batch_id=%s AND chain_id=%s AND asset_scope=%s AND stream_kind=%s AND positions @> %s::bigint',(uuid.UUID(str(batch_id)),CHAIN,ASSET,'transfers',pos))

class Query:
 def __init__(self,db):self.db=db
 def block(self,h):
  h,_=valid_range(h,h);batches=self.db.batches(h,h);cov=coverage(batches,h,h)
  if not cov['complete_for_requested_range']:raise NotCovered(json.dumps(cov))
  rows=self.db.ch('SELECT position,tx_id,event_path,from_id,to_id,toString(amount_raw) AS amount_raw,decimals,block_hash,toString(block_time) AS block_time FROM omega_psi_v4.transfers WHERE chain_id=728126428 AND asset_id=1 AND position={pos:UInt64} AND batch_id IN ('+as_uuids(batches)+') ORDER BY tx_index,event_seq LIMIT 101',{'pos':h})
  unique=unique_transfers(rows)
  return {'source':'OmegaPsi V4 published batches','chain_id':CHAIN,'asset':'TRON USDT','coverage':cov,'transfers':unique[:MAX_RESULT],'truncated':len(rows)>MAX_RESULT}
 def tx(self,h):
  h=tx_hash(h);lookup=self.db.ch('SELECT DISTINCT position,batch_id FROM omega_psi_v4.tx_lookup WHERE chain_id=728126428 AND tx_id={tx:String} AND asset_id=1 LIMIT 9',{'tx':h})
  if len(lookup)>8:raise Conflict('multiple ambiguous lookup records')
  eligible=[]
  for item in lookup:eligible.extend(self.db.check_batch(item['batch_id'],int(item['position'])))
  if not eligible:raise NotCovered('transaction not found in published data; absence not proven')
  positions=sorted(set(int(x['position']) for x in lookup));
  if len(positions)!=1:raise Conflict('conflicting published transaction positions')
  pos=positions[0];rows=self.db.ch('SELECT position,tx_id,event_path,from_id,to_id,toString(amount_raw) AS amount_raw,decimals,block_hash,toString(block_time) AS block_time FROM omega_psi_v4.transfers WHERE chain_id=728126428 AND asset_id=1 AND position={pos:UInt64} AND tx_id={tx:String} AND batch_id IN ('+as_uuids(eligible)+') ORDER BY event_seq LIMIT 101',{'pos':pos,'tx':h})
  return {'source':'OmegaPsi V4 published batches','chain_id':CHAIN,'asset':'TRON USDT','transaction_hash':h,'block':pos,'coverage':coverage(eligible,pos,pos),'transfers':unique_transfers(rows)[:MAX_RESULT],'truncated':len(rows)>MAX_RESULT}
 def graph(self,address,a,b,include=(),exclude=()):
  if not ADDRESS.fullmatch(address):raise ValueError('TRON T-address required')
  a,b=valid_range(a,b);batches=self.db.batches(a,b);cov=coverage(batches,a,b)
  if not batches:raise NotCovered(json.dumps(cov))
  # Query de-duplicated actual movements on the address primary-key prefix and bounded range.
  rows=self.db.ch('SELECT direction,counterparty_id,toString(sum(amount)) AS total_raw,count() AS transfer_count, countIf(min_amount!=max_amount) AS conflicts FROM (SELECT direction,counterparty_id,position,tx_id,event_path,min(amount_raw) AS amount,min(amount_raw) AS min_amount,max(amount_raw) AS max_amount FROM omega_psi_v4.movements WHERE chain_id=728126428 AND asset_id=1 AND subject_kind=\'address\' AND subject_id={addr:String} AND position BETWEEN {start:UInt64} AND {end:UInt64} AND batch_id IN ('+as_uuids(batches)+') GROUP BY direction,counterparty_id,position,tx_id,event_path) GROUP BY direction,counterparty_id ORDER BY toUInt256(total_raw) DESC LIMIT 101',{'addr':address,'start':a,'end':b})
  if any(int(r['conflicts']) for r in rows):raise Conflict('conflicting published movement values')
  if any(not ADDRESS.fullmatch(x) for x in (*include,*exclude)) or len(include)+len(exclude)>100:raise ValueError('invalid include/exclude')
  out=[r for r in rows[:MAX_RESULT] if (not include or r['counterparty_id'] in include) and r['counterparty_id'] not in exclude]
  return {'source':'OmegaPsi V4 published batches','chain_id':CHAIN,'asset':'TRON USDT','address':address,'coverage':cov,'edges':out,'truncated':len(rows)>MAX_RESULT,'filters_apply_to_top_100_edges':True,'risk':{'status':'not_validated'}}

COVERAGE_LOCK=threading.Lock(); COVERAGE_CACHE=None; COVERAGE_TIME=0.0

def coverage_summary():
 global COVERAGE_CACHE,COVERAGE_TIME
 with COVERAGE_LOCK:
  now=time.monotonic()
  if COVERAGE_CACHE is not None and now-COVERAGE_TIME<900:return COVERAGE_CACHE
  row=DB().pg("SELECT count(*) AS batches, range_agg(positions) AS ranges FROM omega_psi_v4.published_batches WHERE chain_id=%s AND asset_scope=%s AND stream_kind=%s",(CHAIN,ASSET,'transfers'))[0]
  ranges=[[int(r.lower),int(r.upper)-1] for r in row['ranges']] if row['ranges'] else []
  if not ranges:raise Unavailable('no published coverage')
  covered=sum(b-a+1 for a,b in ranges); span=ranges[-1][1]-ranges[0][0]+1
  COVERAGE_CACHE={'source':'OmegaPsi V4 publication metadata','as_of':datetime.now(timezone.utc).isoformat(),'chain_id':CHAIN,'asset':'TRON USDT','published_batches':int(row['batches']),'published_ranges':ranges,'published_positions':covered,'span':[ranges[0][0],ranges[-1][1]],'span_positions':span,'gap_positions':span-covered,'coverage_percent':round(100*covered/span,4),'scope':'within first and last published position; not current network head','data_integrity':'publication metadata, not a complete event-by-event audit'};COVERAGE_TIME=now;return COVERAGE_CACHE

class Handler(BaseHTTPRequestHandler):
 server_version='OmegaPsi';sys_version=''
 def send_json(self,code,body):
  data=json.dumps(body,ensure_ascii=False,default=str).encode();self.send_response(code);self.send_header('Content-Type','application/json; charset=utf-8');self.send_header('Cache-Control','no-store');self.send_header('X-Content-Type-Options','nosniff');self.send_header('Content-Length',str(len(data)));self.end_headers();self.wfile.write(data)
 def do_POST(self):self.send_json(405,{'error':'only GET read queries supported'})
 def do_GET(self):
  if not SLOTS.acquire(blocking=False):return self.send_json(429,{'error':'busy'})
  try:
   u=urllib.parse.urlsplit(self.path);q=urllib.parse.parse_qs(u.query,max_num_fields=100);p=u.path.rstrip('/').split('/');svc=Query(DB())
   if u.path=='/healthz':
    db=DB();db.pg('SELECT 1 AS ok');db.ch('SELECT 1 AS ok');return self.send_json(200,{'service':'omega-psi-readonly','status':'ready','scope':'published TRON USDT'})
   if u.path=='/v1/psi/coverage':return self.send_json(200,coverage_summary())
   if len(p)==5 and p[1:3]==['v1','psi']:
    if p[3]=='block':return self.send_json(200,svc.block(int(p[4])))
    if p[3]=='tx':return self.send_json(200,svc.tx(p[4]))
    if p[3]=='graph':return self.send_json(200,svc.graph(p[4],q['from'][0],q['to'][0],q.get('include',[]),q.get('exclude',[])))
   return self.send_json(404,{'error':'route not supported'})
  except NotCovered as e:return self.send_json(404,{'error':'not covered','detail':str(e)})
  except Conflict as e:return self.send_json(409,{'error':str(e)})
  except (ValueError,KeyError,IndexError):return self.send_json(400,{'error':'invalid request'})
  except (Unavailable,psycopg.Error,OSError):return self.send_json(503,{'error':'published data unavailable or query limit reached'})
  finally:SLOTS.release()
if __name__=='__main__':ThreadingHTTPServer(('127.0.0.1',int(os.environ.get('PSI_PORT','18675'))),Handler).serve_forever()
