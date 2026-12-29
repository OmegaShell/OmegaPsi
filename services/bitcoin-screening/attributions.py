import yaml,json,subprocess,datetime,re,hashlib,collections
from pathlib import Path
ROOT=Path(__file__).parent
BASE58='123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz'
CHARSET='qpzry9x8gf2tvdw0s3jn54khce6mua7l'
def valid(a):
 if not isinstance(a,str):return False
 if re.fullmatch(r'[13][1-9A-HJ-NP-Za-km-z]{25,34}',a):
  n=0
  for ch in a:n=n*58+BASE58.index(ch)
  b=b'\0'*(len(a)-len(a.lstrip('1')))+n.to_bytes((n.bit_length()+7)//8,'big')
  return len(b)==25 and b[0] in (0,5) and hashlib.sha256(hashlib.sha256(b[:-4]).digest()).digest()[:4]==b[-4:]
 if not re.fullmatch(r'bc1[ac-hj-np-z02-9]{11,87}',a) or len(a)>90:return False
 vals=[CHARSET.index(x) for x in a[3:]]
 ck=1
 for x in [3,3,0,2,3]+vals:
  top=ck>>25;ck=(ck&0x1ffffff)<<5^x
  for i,g in enumerate([0x3b6a57b2,0x26508e6d,0x1ea119fa,0x3d4233dd,0x2a1462b3]):
   if top>>i&1:ck^=g
 ver=vals[0];bits=0;acc=0;prog=[]
 for x in vals[1:-6]:
  acc=(acc<<5)|x;bits+=5
  if bits>=8:bits-=8;prog.append((acc>>bits)&255)
 return ver<=16 and 2<=len(prog)<=40 and bits<5 and not (acc&((1<<bits)-1)) and (ver!=0 or len(prog) in (20,32)) and ck==(1 if ver==0 else 0x2bc830a3)
def normalized(a):
 if isinstance(a,str) and a.startswith("BC1") and a==a.upper():a=a.lower()
 return a if valid(a) else None
def run():
 s=json.load(open('/home/omega/deploy/omega-psi-bitcoin-stage/bitcoin-ofac.json'))
 records=collections.defaultdict(list);sources=[]
 meta={k:v for k,v in s.items() if k not in ('addresses',)}
 meta.update({'source_id':'ofac_sdn','type':'sanctions','confidence':'official_list'})
 for a in s['addresses']:
  if (a:=normalized(a)):records[a].append({'source_id':'ofac_sdn','type':'sanctions','source_url':s['source_url'],'source_published_at':s['source_published_at'],'last_synced_at':s['last_synced_at'],'confidence':'official_list','severity':'listed'})
 meta['validated_unique_addresses']=sum(1 for a in records);sources.append(meta)
 repo=ROOT/'tags-source';rev=subprocess.check_output(['git','-C',str(repo),'rev-parse','HEAD'],text=True).strip()
 names=['ransomware','ransomwhere','sextortion_excello','sextortion_talos','electrum_phishing','twitter_hack_scam','africrypt-hack','binance_hack']
 synced=datetime.datetime.now(datetime.timezone.utc).isoformat()
 for name in names:
  p=yaml.safe_load(subprocess.check_output(['git','-C',str(repo),'show',f'HEAD:packs/{name}.yaml']));count=0;skipped=0
  for tag in p.get('tags',[]):
   if str(tag.get('currency',p.get('currency',''))).upper()!='BTC':continue
   a=normalized(str(tag.get('address','')))
   src=tag.get('source',p.get('source'))
   if not a or not isinstance(src,str) or not src.startswith('https://'):skipped+=1;continue
   item={'source_id':'graphsense_'+name,'type':str(tag.get('abuse',p.get('abuse','documented_attribution'))),'label':str(tag.get('label',p.get('label',p['title']))),'source_url':src,'record_published_at':str(tag['lastmod']) if 'lastmod' in tag else None,'source_pack_lastmod':str(p.get('lastmod','unknown')),'last_synced_at':synced,'confidence':str(tag.get('confidence',p.get('confidence','unknown'))),'severity':'documented','repository_commit':rev,'source_url_for_pack':f'https://github.com/graphsense/graphsense-tagpacks/blob/{rev}/packs/{name}.yaml'}
   if item not in records[a]:records[a].append(item);count+=1
  sources.append({'source_id':'graphsense_'+name,'title':p['title'],'source_url':p.get('source'), 'source_pack_lastmod':str(p.get('lastmod','unknown')),'last_synced_at':synced,'count':count,'excluded':skipped,'repository_commit':rev,'license':'MIT (tagpack repository)','type':str(p.get('abuse','documented_attribution'))})
 doc={'unique_addresses':len(records),'sources':sources,'records':records}
 tmp=ROOT/'attributions.tmp';tmp.write_text(json.dumps(doc,default=str,separators=(',',':')));tmp.replace(ROOT/'attributions.json')
 print('unique',len(records),'records',sum(map(len,records.values())));print([(x['source_id'],x.get('count',x.get('validated_unique_addresses'))) for x in sources])
if __name__=='__main__':run()
