"""OmegaPsi transaction-local graph, read-only data from OmegaPi RPC.
Does not claim any indexed coverage. No DB, transaction broadcasts or credentials.
"""
import re, json, hashlib, urllib.request, urllib.error, threading, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from collections import OrderedDict
from datetime import datetime,timezone
from urllib.parse import urlsplit
CHAINS={1:"ETH",56:"BNB",137:"POL",42161:"ETH",10:"ETH",43114:"AVAX",7686600:"",7686601:"",919193:"KHAS",728126428:"TRX"}
TRON=728126428
USDT_TRON="0xa614f803b6fd780986a42c78ec9c7f77e6ded13c"
TRANSFER="0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
HASH=re.compile(r"^0x[0-9a-f]{64}$",re.I)
ADDR=re.compile(r"^0x[0-9a-f]{40}$",re.I)
WORD=re.compile(r"^0x[0-9a-f]{64}$",re.I)
TADDR=re.compile(r"^0x0{24}[0-9a-f]{40}$",re.I)
B58="123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
MAX_LOGS=2000; MAX_EDGES=250
CACHE=OrderedDict(); LOCK=threading.Lock(); SLOTS=threading.BoundedSemaphore(3)
def utc():return datetime.now(timezone.utc).isoformat()
def fromhex(x):
    if isinstance(x,str) and ADDR.fullmatch(x):return x.lower()
    return None
def topic(x):
    return "0x"+x[-40:].lower() if isinstance(x,str) and TADDR.fullmatch(x) else None
def display(a,chain):
    if chain!=TRON:return a
    raw=bytes.fromhex("41"+a[2:]); raw+=hashlib.sha256(hashlib.sha256(raw).digest()).digest()[:4]
    n=int.from_bytes(raw,"big");out=""
    while n:n,r=divmod(n,58);out=B58[r]+out
    return out
def qty(x):
    if not isinstance(x,str) or not re.fullmatch(r"0x[0-9a-fA-F]+",x):raise ValueError("Invalid RPC quantity")
    return int(x,16)
def units(n,d):
    q,r=divmod(n,10**d);f=f"{r:0{d}d}".rstrip("0");return str(q)+("."+f if f else "")
def rpc(chain,method,params):
    url="https://rpcnode.ir/pi/api/raakh" if chain==919193 else "https://api.rpcnode.ir/main/evm/"+str(chain)
    body=json.dumps({"jsonrpc":"2.0","id":1,"method":method,"params":params}).encode()
    req=urllib.request.Request(url,body,{"Content-Type":"application/json","Accept":"application/json"})
    with urllib.request.urlopen(req,timeout=8) as response:
        raw=response.read(1_200_001)
        if len(raw)>1_200_000:raise ValueError("RPC response exceeds bound")
        d=json.loads(raw)
    if d.get("error") or not isinstance(d.get("result"),dict):raise ValueError("RPC result unavailable")
    return d["result"]
def graph(chain,h):
    h=h.lower();k=(chain,h)
    with LOCK:
        cached=CACHE.get(k)
        if cached and time.monotonic()-cached[0]<120:return cached[1]
    tx=rpc(chain,"eth_getTransactionByHash",[h]);receipt=rpc(chain,"eth_getTransactionReceipt",[h])
    if str(tx.get("hash","")).lower()!=h or str(receipt.get("transactionHash","")).lower()!=h:raise ValueError("Response transaction hash mismatch")
    if qty(tx["blockNumber"])!=qty(receipt["blockNumber"]) or tx.get("blockHash")!=receipt.get("blockHash"):raise ValueError("Response block mismatch")
    block=qty(tx["blockNumber"]);status=qty(receipt["status"]) if receipt.get("status") is not None else None
    logs=receipt.get("logs")
    if not isinstance(logs,list):raise ValueError("Receipt logs unavailable")
    edges=[];src=fromhex(tx.get("from"));dst=fromhex(tx.get("to") or receipt.get("contractAddress"))
    if src and dst:
        raw=qty(tx["value"]);cur=CHAINS[chain]
        e={"from":display(src,chain),"to":display(dst,chain),"kind":"call","relation":"failed_call" if status==0 else "call","raw_amount":str(raw)}
        if raw and cur and status!=0:e.update(relation="requested_native",amount=units(raw,6 if chain==TRON else 18),asset=cur)
        edges.append(e)
    truncated=len(logs)>MAX_LOGS
    if status!=0:
        for log in logs[:MAX_LOGS]:
            if log.get("removed") is True or str(log.get("transactionHash","")).lower()!=h:continue
            topics=log.get("topics");contract=fromhex(log.get("address"))
            if not contract or not isinstance(topics,list) or len(topics) not in (3,4) or str(topics[0]).lower()!=TRANSFER:continue
            a=topic(topics[1]);b=topic(topics[2]);raw=topics[3] if len(topics)==4 else log.get("data")
            if not a or not b or not isinstance(raw,str) or not WORD.fullmatch(raw):continue
            n=int(raw,16);edge={"from":display(a,chain),"to":display(b,chain),"kind":"transfer","contract":display(contract,chain),"raw_amount":str(n),"relation":"nft_transfer" if len(topics)==4 else "token_transfer"}
            if chain==TRON and contract==USDT_TRON and len(topics)==3:edge.update(amount=units(n,6),asset="USDT TRC20")
            edges.append(edge)
            if len(edges)>=MAX_EDGES:truncated=True;break
    d={"source":"OmegaPsi transaction graph derived from OmegaPi RPC","indexed":False,"chain_id":chain,"transaction_hash":h,"block":block,"receipt_status":status,"observed_logs":len(logs),"truncated":truncated,"as_of":utc(),"edges":edges,"limits":"Transaction call and recognized receipt Transfer logs only; no history-wide graph or unverified traces."}
    with LOCK:
        CACHE[k]=(time.monotonic(),d)
        while len(CACHE)>128:CACHE.popitem(last=False)
    return d
class H(BaseHTTPRequestHandler):
    def send(self,status,d):
        raw=json.dumps(d,separators=(",",":")).encode();self.send_response(status);self.send_header("Content-Type","application/json");self.send_header("Content-Length",str(len(raw)));self.send_header("Cache-Control","no-store");self.end_headers();self.wfile.write(raw)
    def do_GET(self):
        path=urlsplit(self.path).path
        if path=="/healthz":return self.send(200,{"status":"ready","service":"omega-psi-rpc-graph","source":"OmegaPi RPC","indexed":False})
        m=re.fullmatch(r"/psi/api/v1/psi/rpc-graph/(\d+)/(0x[0-9a-fA-F]{64})",path)
        if not m:return self.send(404,{"error":"unknown route"})
        chain=int(m[1]);h=m[2]
        if chain not in CHAINS:return self.send(404,{"error":"unsupported receipt network"})
        if not SLOTS.acquire(blocking=False):return self.send(429,{"error":"busy"})
        try:self.send(200,graph(chain,h))
        except (ValueError,KeyError,TypeError,urllib.error.URLError,TimeoutError):self.send(503,{"error":"Verified transaction or receipt unavailable","indexed":False})
        finally:SLOTS.release()
    def do_POST(self):self.send(405,{"error":"read-only"})
    def log_message(self,fmt,*args):print("rpc-graph",self.command,self.path.split("?")[0],flush=True)
if __name__=="__main__":ThreadingHTTPServer(("127.0.0.1",18677),H).serve_forever()
