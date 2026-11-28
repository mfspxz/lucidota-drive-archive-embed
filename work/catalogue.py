import sqlite3,json,pathlib,hashlib,datetime,argparse
ROOT=pathlib.Path(__file__).resolve().parent
def now(): return datetime.datetime.now(datetime.timezone.utc).isoformat()
def key(*p): return hashlib.sha256(json.dumps(p,ensure_ascii=False).encode()).hexdigest()
def connect():
 c=sqlite3.connect(ROOT/'state.sqlite',timeout=120);c.execute('PRAGMA journal_mode=DELETE');c.execute('PRAGMA busy_timeout=120000');c.execute('PRAGMA foreign_keys=ON');c.executescript('''
 CREATE TABLE IF NOT EXISTS sources(id TEXT PRIMARY KEY,name TEXT,mime TEXT,kind TEXT,metadata_json TEXT,observed_at TEXT,status TEXT DEFAULT 'inventoried');
 CREATE TABLE IF NOT EXISTS observations(receipt TEXT,source_id TEXT,metadata_json TEXT,observed_at TEXT,PRIMARY KEY(receipt,source_id));
 CREATE TABLE IF NOT EXISTS tasks(id TEXT PRIMARY KEY,source_id TEXT,version TEXT,operation TEXT,config TEXT,state TEXT DEFAULT 'pending',attempts INTEGER DEFAULT 0,lease_owner TEXT,lease_until TEXT,next_retry TEXT,error TEXT);
 CREATE TABLE IF NOT EXISTS dependencies(task_id TEXT,requires_id TEXT,PRIMARY KEY(task_id,requires_id));
 CREATE TABLE IF NOT EXISTS receipts(id TEXT PRIMARY KEY,operation TEXT,started_at TEXT,ended_at TEXT,status TEXT,evidence_path TEXT,evidence_sha256 TEXT);
 CREATE TABLE IF NOT EXISTS exceptions(id TEXT PRIMARY KEY,source_id TEXT,stage TEXT,reason TEXT,evidence TEXT,status TEXT);
 CREATE TABLE IF NOT EXISTS timestamps(id TEXT PRIMARY KEY,source_id TEXT,kind TEXT,raw TEXT,normalized TEXT,timezone TEXT,precision TEXT,reliability TEXT,evidence TEXT);
 CREATE TABLE IF NOT EXISTS chunks(id TEXT PRIMARY KEY,source_id TEXT REFERENCES sources(id),source_hash TEXT,heading_json TEXT,line_start INTEGER,line_end INTEGER,text TEXT,sha256 TEXT);
 CREATE VIRTUAL TABLE IF NOT EXISTS fulltext USING fts5(chunk_id UNINDEXED,source_id UNINDEXED,text);
 CREATE TABLE IF NOT EXISTS embeddings(chunk_id TEXT,model TEXT,dimensions INTEGER,config TEXT,source_hash TEXT,vector BLOB,created_at TEXT,PRIMARY KEY(chunk_id,model,config));
 CREATE TABLE IF NOT EXISTS graph_nodes(id TEXT PRIMARY KEY,graph TEXT,type TEXT,source_id TEXT,properties TEXT,status TEXT);
 CREATE TABLE IF NOT EXISTS graph_edges(id TEXT PRIMARY KEY,graph TEXT,subject TEXT,predicate TEXT,object TEXT,source_id TEXT,evidence TEXT,method TEXT,confidence REAL,status TEXT);
 CREATE TABLE IF NOT EXISTS archive_members(id TEXT PRIMARY KEY,archive_hash TEXT,path TEXT,ancestry TEXT,sha256 TEXT,size INTEGER,state TEXT,exception TEXT);
 CREATE TABLE IF NOT EXISTS conversations(id TEXT PRIMARY KEY,source_id TEXT,provider TEXT,record_pointer TEXT,raw_json TEXT);
 CREATE TABLE IF NOT EXISTS messages(id TEXT PRIMARY KEY,conversation_id TEXT,provider_message_id TEXT,parent_ids TEXT,role TEXT,text TEXT,raw_json TEXT,record_pointer TEXT);
 CREATE TABLE IF NOT EXISTS moves(id TEXT PRIMARY KEY,source_id TEXT,original_parents TEXT,destination TEXT,precondition_version TEXT,rationale TEXT,confidence REAL,state TEXT,rollback TEXT);
 CREATE TABLE IF NOT EXISTS checkpoints(scope TEXT PRIMARY KEY,cursor TEXT,evidence_path TEXT,status TEXT,observed_at TEXT);
 ''')
 c.executescript('''
 CREATE INDEX IF NOT EXISTS tasks_source_operation ON tasks(source_id,operation,state);
 CREATE INDEX IF NOT EXISTS tasks_queue ON tasks(operation,state,next_retry);
 CREATE INDEX IF NOT EXISTS chunks_source ON chunks(source_id,line_start,line_end);
 CREATE INDEX IF NOT EXISTS receipts_operation ON receipts(operation,status);
 CREATE INDEX IF NOT EXISTS graph_nodes_source ON graph_nodes(source_id,graph,type);
 CREATE INDEX IF NOT EXISTS graph_edges_source ON graph_edges(source_id,graph);
 CREATE INDEX IF NOT EXISTS messages_conversation ON messages(conversation_id);
 CREATE TABLE IF NOT EXISTS fts_source_rows(fts_rowid INTEGER PRIMARY KEY,source_id TEXT NOT NULL);
 CREATE INDEX IF NOT EXISTS fts_source_rows_source ON fts_source_rows(source_id);
 CREATE TABLE IF NOT EXISTS performance_migrations(id TEXT PRIMARY KEY,completed_at TEXT);
 CREATE TABLE IF NOT EXISTS stage_cache(id TEXT PRIMARY KEY,source_id TEXT,source_hash TEXT,config TEXT,operation TEXT,completed_at TEXT,evidence TEXT);
 ''')
 if not c.execute("select 1 from performance_migrations where id='fts-row-map-v1'").fetchone():
  with c:
   c.execute('insert or replace into fts_source_rows select rowid,source_id from fulltext')
   c.execute('insert into performance_migrations values(?,?)',('fts-row-map-v1',now()))
 return c

def delete_fulltext(c,source_id):
 rows=c.execute('select fts_rowid from fts_source_rows where source_id=?',(source_id,)).fetchall()
 c.executemany('delete from fulltext where rowid=?',rows)
 c.execute('delete from fts_source_rows where source_id=?',(source_id,))

def insert_fulltext(c,chunk_id,source_id,text):
 row=c.execute('insert into fulltext values(?,?,?)',(chunk_id,source_id,text))
 c.execute('insert into fts_source_rows values(?,?)',(row.lastrowid,source_id))
def ingest(c,p):
 b=p.read_bytes();r=json.loads(b);ts=r.get('observed_at',now());d=r.get('response',{}).get('structuredContent',{});items=d.get('results',d.get('files',[]));receipt=str(p.relative_to(ROOT))
 if c.execute('select 1 from receipts where id=?',(receipt,)).fetchone(): return
 with c:
  c.execute('insert into receipts values(?,?,?,?,?,?,?)',(receipt,'inventory_read',r.get('started_at'),ts,'verified',receipt,hashlib.sha256(b).hexdigest()))
  for f in items:
   fid=f['id'];j=json.dumps(f,ensure_ascii=False);mime=f.get('mime_type');kind=f.get('file_or_folder');ver=f.get('updated_at',f.get('modified_time','unknown'))
   c.execute('insert or replace into observations values(?,?,?,?)',(receipt,fid,j,ts))
   c.execute('insert or replace into sources(id,name,mime,kind,metadata_json,observed_at) values(?,?,?,?,?,?)',(fid,f.get('title'),mime,kind,j,ts))
   ops=['metadata','enumerate_children'] if kind=='folder' else ['metadata','preserve_bytes','extract','classify','index','verify']
   prev=None
   for op in ops:
    tid=key(fid,ver,op,'v1');c.execute('insert or ignore into tasks(id,source_id,version,operation,config) values(?,?,?,?,?)',(tid,fid,ver,op,'v1'))
    if prev:c.execute('insert or ignore into dependencies values(?,?)',(tid,prev))
    prev=tid
   for typ in ['created_at','updated_at','created_time','modified_time']:
    raw=f.get(typ)
    if raw:c.execute('insert or ignore into timestamps values(?,?,?,?,?,?,?,?,?)',(key(fid,typ,raw),fid,'provider_'+typ,raw,raw,'UTC' if raw.endswith('Z') else 'unknown','provider-reported','verified provider metadata; not authorship',receipt))
   c.execute('insert or replace into graph_nodes values(?,?,?,?,?,?)',(fid,'knowledge','folder' if kind=='folder' else 'document',fid,j,'verified'))
   for parent in f.get('parent_ids') or []:c.execute('insert or replace into graph_edges values(?,?,?,?,?,?,?,?,?,?)',(key(fid,'parent',parent),'knowledge',fid,'parent',parent,fid,receipt,'provider metadata',1,'verified'))
  if receipt.startswith('pages/') or receipt=='evidence/page1.json':c.execute('insert or replace into checkpoints values(?,?,?,?,?)',('search_supported',d.get('next_page_token'),receipt,'pending' if d.get('next_page_token') else 'exhausted_connector_results',ts))
def main():
 p=argparse.ArgumentParser();p.add_argument('command',choices=['ingest','counts','search','timeline','claim']);p.add_argument('value',nargs='?');a=p.parse_args();c=connect()
 if a.command=='ingest':
  paths=[ROOT/'evidence/root.json',ROOT/'evidence/catalog.json',ROOT/'evidence/page1.json']+sorted((ROOT/'pages').glob('*.json'))+sorted((ROOT/'folder-pages').glob('*.json'))
  for f in paths:
   if f.exists():ingest(c,f)
  print(json.dumps(dict(c.execute('select kind,count(*) from sources group by kind'))))
 elif a.command=='counts':
  for table in ['sources','chunks','embeddings','archive_members','conversations','messages','moves','timestamps','graph_nodes','graph_edges']:print(table,c.execute('select count(*) from '+table).fetchone()[0])
 elif a.command=='search':
  print(json.dumps(c.execute('select source_id,text from fulltext where fulltext match ? limit 20',(a.value,)).fetchall(),ensure_ascii=False))
 elif a.command=='timeline':print(json.dumps(c.execute('select * from timestamps where source_id=?',(a.value,)).fetchall()))
 elif a.command=='claim':
  c.execute('BEGIN IMMEDIATE');t=now();c.execute("update tasks set state='pending',lease_owner=NULL,lease_until=NULL where state='running' and lease_until < ?",(t,));row=c.execute("select id from tasks t where state='pending' and attempts<3 and (next_retry is null or next_retry<=?) and not exists(select 1 from dependencies d join tasks r on d.requires_id=r.id where d.task_id=t.id and r.state!='verified') limit 1",(t,)).fetchone()
  if row:c.execute("update tasks set state='running',attempts=attempts+1,lease_owner=?,lease_until=? where id=?",(a.value or 'worker', (datetime.datetime.now(datetime.timezone.utc)+datetime.timedelta(minutes=15)).isoformat(),row[0]))
  c.commit();print(row)
if __name__=='__main__': main()
