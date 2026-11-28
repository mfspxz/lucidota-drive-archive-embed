import re,json,pathlib,hashlib,datetime
from catalogue import ROOT,connect,key,now
OBJ=ROOT/'archive-objects'
PATTERNS=[
 re.compile(r'^\[([^\]]+)\]\s*([^:]+):\s?(.*)$'),
 re.compile(r'^(\d{1,2}/\d{1,2}/\d{2,4},?\s+\d{1,2}:\d{2}(?::\d{2})?(?:\s*[APap][Mm])?)\s+-\s+([^:]+):\s?(.*)$'),
 re.compile(r'^(\d{4}-\d{2}-\d{2},\s+\d{1,2}:\d{2}[\s\u202f]*(?:[AaPp]\.?[Mm]\.))\s+-\s+([^:]+):\s?(.*)$')]
def parse(text):
 msgs=[];current=None
 for line_no,line in enumerate(text.splitlines(),1):
  m=next((p.match(line) for p in PATTERNS if p.match(line)),None)
  if m:
   current={'raw_timestamp':m[1],'sender':m[2].strip(),'text':m[3],'line_start':line_no,'line_end':line_no};msgs.append(current)
  elif current is not None:
   current['text']+='\n'+line;current['line_end']=line_no
  elif line.strip():
   msgs.append({'raw_timestamp':None,'sender':None,'text':line,'line_start':line_no,'line_end':line_no,'system_or_unparsed':True});current=msgs[-1]
 return msgs
if __name__=='__main__':
 c=connect();conv_count=msg_count=skipped=0
 import time
 started_clock=time.perf_counter()
 config=hashlib.sha256(pathlib.Path(__file__).read_bytes()).hexdigest()
 c.execute('create table if not exists conversation_occurrences(id TEXT PRIMARY KEY,conversation_id TEXT,source_id TEXT,archive_member_id TEXT,archive_occurrence_id TEXT,evidence TEXT)')
 rows=c.execute("select id,path,sha256,ancestry from archive_members where state='verified' and lower(path) like 'whatsapp chat%.txt'").fetchall()
 with c:
  for mid,path,sha,ancestry in rows:
   cache_id=key(mid,sha,'conversation_normalization',config)
   cid='conversation:'+key('whatsapp',mid,sha)
   if c.execute('select 1 from stage_cache where id=?',(cache_id,)).fetchone():
    # New archive occurrences must still receive provenance on a cached parse.
    for occurrence_id,source_id,occurrence_ancestry in c.execute('select id,source_id,ancestry from archive_occurrences where archive_member_id=?',(mid,)).fetchall():
     c.execute('insert or ignore into conversation_occurrences values(?,?,?,?,?,?)',(key(cid,occurrence_id),cid,source_id,mid,occurrence_id,occurrence_ancestry))
    skipped+=1;continue
   p=OBJ/sha
   try:text=p.read_text(encoding='utf-8-sig')
   except UnicodeDecodeError:
    c.execute('insert or replace into exceptions values(?,?,?,?,?,?)',(key(mid,'whatsapp-decode'),mid,'conversation_normalization','unsupported text encoding',path,'open'));continue
   cid='conversation:'+key('whatsapp',mid,sha);record={'provider':'whatsapp','archive_member_id':mid,'path':path,'sha256':sha,'ancestry':json.loads(ancestry),'branch_model':'linear export; no branch metadata present'}
   c.execute('insert or replace into sources(id,name,mime,kind,metadata_json,observed_at,status) values(?,?,?,?,?,?,?)',(mid,path,'text/plain','archive_member',json.dumps(record),now(),'indexed'))
   c.execute('insert or replace into conversations values(?,?,?,?,?)',(cid,mid,'whatsapp',json.dumps({'line_start':1,'line_end':len(text.splitlines())}),json.dumps(record)))
   if c.execute("select 1 from sqlite_master where type='table' and name='archive_occurrences'").fetchone():
    for occurrence_id,source_id,occurrence_ancestry in c.execute('select id,source_id,ancestry from archive_occurrences where archive_member_id=?',(mid,)).fetchall():
     c.execute('insert or replace into conversation_occurrences values(?,?,?,?,?,?)',(key(cid,occurrence_id),cid,source_id,mid,occurrence_id,occurrence_ancestry))
   c.execute("delete from messages where conversation_id=?",(cid,));previous=None
   addrs={}
   for i,m in enumerate(parse(text)):
    msgid='message:'+key(cid,i,m['line_start'],m['text']);raw={**m,'source_sha256':sha,'record_pointer':{'line_start':m['line_start'],'line_end':m['line_end']}}
    parents=[] if previous is None else [previous]
    c.execute('insert into messages values(?,?,?,?,?,?,?,?)',(msgid,cid,None,json.dumps(parents),'system' if m.get('system_or_unparsed') else 'participant',m['text'],json.dumps(raw),json.dumps(raw['record_pointer'])))
    c.execute('insert or replace into graph_nodes values(?,?,?,?,?,?)',(msgid,'knowledge','message',mid,json.dumps({'conversation_id':cid,'sender_recorded':m.get('sender'),'record_pointer':raw['record_pointer']}),'verified'))
    c.execute('insert or replace into graph_edges values(?,?,?,?,?,?,?,?,?,?)',(key(cid,'contains',msgid),'knowledge',cid,'contains',msgid,mid,json.dumps(raw['record_pointer']),'normalized exact export record',1.0,'verified'))
    if m.get('raw_timestamp'):
     c.execute('insert or replace into timestamps values(?,?,?,?,?,?,?,?,?)',(key(msgid,'raw-time'),msgid,'conversation_message_timestamp',m['raw_timestamp'],None,'unknown','as recorded','verified raw; normalization withheld because locale/timezone are unknown',msgid))
    previous=msgid;msg_count+=1
   c.execute('insert or replace into graph_nodes values(?,?,?,?,?,?)',(cid,'knowledge','conversation',mid,json.dumps(record),'verified'));conv_count+=1
   c.execute('insert into stage_cache values(?,?,?,?,?,?,?)',(cache_id,mid,sha,config,'conversation_normalization',now(),json.dumps({'object':str(p.relative_to(ROOT)),'method':'executed exact export parser'})))
 print(json.dumps({'conversations':conv_count,'messages':msg_count,'unchanged_skipped':skipped,'seconds':time.perf_counter()-started_clock,'integrity':c.execute('pragma integrity_check').fetchone()[0]}))
