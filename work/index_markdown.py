import json,re,hashlib,argparse,time
from catalogue import ROOT,connect,key,now,delete_fulltext,insert_fulltext
def blocks(lines):
 start=0;fence=None
 for i,line in enumerate(lines):
  m=re.match(r'^\s{0,3}(`{3,}|~{3,})',line)
  if m:
   if fence is None:fence=m[1][0]
   elif m[1][0]==fence:fence=None
  if i>start and fence is None and (re.match(r'^#{1,6}\s',line) or not lines[i-1].strip()):
   yield start,i;start=i
 if start<len(lines):yield start,len(lines)
def index(c,f):
 fid=f.name;b=f.read_bytes();h=hashlib.sha256(b).hexdigest();op=key(fid,h,'markdown','v1')
 if c.execute('select 1 from receipts where id=?',(op,)).fetchone():return
 started=now()
 try:text=b.decode('utf-8')
 except UnicodeDecodeError:
  with c:c.execute('insert or replace into exceptions values(?,?,?,?,?,?)',(op,fid,'extraction','non-UTF8 needs encoding detection',str(f),'open'))
  return
 lines=text.splitlines(keepends=True);heads=[];spans=[]
 for a,z in blocks(lines):
  m=re.match(r'^(#{1,6})\s+(.+)',lines[a])
  if m:
   depth=len(m[1]);heads=heads[:depth-1];heads.append(m[2].strip())
  s=a;count=0
  for i in range(a,z):
   if count+len(lines[i])>6000 and i>s:spans.append((s,i,list(heads)));s=i;count=0
   count+=len(lines[i])
  if s<z:spans.append((s,z,list(heads)))
 assert ''.join(''.join(lines[a:z]) for a,z,_ in spans)==text
 with c:
  delete_fulltext(c,fid);c.execute('delete from chunks where source_id=?',(fid,))
  for a,z,heading in spans:
   chunk=''.join(lines[a:z]);ch=hashlib.sha256(chunk.encode()).hexdigest();cid=key(fid,h,a,z,ch,'md-v1')
   c.execute('insert into chunks values(?,?,?,?,?,?,?,?)',(cid,fid,h,json.dumps(heading),a+1,z,chunk,ch))
   insert_fulltext(c,cid,fid,chunk)
   c.execute('insert or ignore into tasks(id,source_id,version,operation,config,state,error) values(?,?,?,?,?,?,?)',(key(cid,h,'embed','pending-model'),fid,h,'embed','pending-model','blocked','No approved executable embedding model verified'))
  for match in re.finditer(r'\[[^\]]*\]\(([^)]+)\)',text):
   target=match[1];c.execute('insert or replace into graph_edges values(?,?,?,?,?,?,?,?,?,?)',(key(fid,h,match.start()),'knowledge',fid,'contains_link',target,fid,json.dumps({'sha256':h,'character_start':match.start(),'character_end':match.end()}),'markdown lexical link; target unresolved',1,'unverified'))
  c.execute("update sources set status='indexed' where id=?",(fid,))
  c.execute("update tasks set state='verified' where source_id=? and operation in ('preserve_bytes','extract','index')",(fid,))
  c.execute('insert into receipts values(?,?,?,?,?,?,?)',(op,'markdown_index',started,now(),'verified',str(f.relative_to(ROOT)),h))
  c.execute('insert or ignore into timestamps values(?,?,?,?,?,?,?,?,?)',(key(fid,op),fid,'index_operation',started,started,'UTC','microsecond','verified own operation',op))
 return len(spans)
if __name__=='__main__':
 parser=argparse.ArgumentParser();parser.add_argument('--limit',type=int,default=500);parser.add_argument('--all',action='store_true');args=parser.parse_args()
 if not 1<=args.limit<=10000:parser.error('--limit must be between 1 and 10000')
 started_clock=time.perf_counter();c=connect();n=processed=0
 condition='' if args.all else "and exists(select 1 from tasks t where t.source_id=s.id and t.operation='index' and t.state='pending')"
 ids=c.execute("select s.id from sources s where s.kind='file' and s.mime='text/markdown' "+condition+" order by s.id").fetchall()
 for (fid,) in ids:
  f=ROOT/'originals'/fid
  if not f.is_file():continue
  n+=index(c,f) or 0;processed+=1
  if processed>=args.limit:break
 print(json.dumps({'processed_sources':processed,'new_chunks':n,'seconds':time.perf_counter()-started_clock,'mode':'all' if args.all else 'pending'}))
