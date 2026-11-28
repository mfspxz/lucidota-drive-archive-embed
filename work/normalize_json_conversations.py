"""Conservative ChatGPT/Claude JSON export normalization; explicit branches only."""
import argparse,datetime,hashlib,json,pathlib,time
from catalogue import ROOT,connect,key,now,insert_fulltext
CONFIG=hashlib.sha256(pathlib.Path(__file__).read_bytes()).hexdigest()

def candidates(obj):
    records=obj if isinstance(obj,list) else obj.get('conversations') if isinstance(obj,dict) and isinstance(obj.get('conversations'),list) else [obj]
    for i,record in enumerate(records):
        if not isinstance(record,dict):continue
        pointer=('/'+str(i)) if isinstance(obj,list) else ('/conversations/'+str(i)) if records is not None and isinstance(obj,dict) and isinstance(obj.get('conversations'),list) else ''
        mapping=record.get('mapping')
        if isinstance(mapping,dict) and any(isinstance(n,dict) and isinstance(n.get('message'),dict) and isinstance(n['message'].get('author'),dict) and 'role' in n['message']['author'] and 'content' in n['message'] for n in mapping.values()):yield 'chatgpt',record,pointer
        elif isinstance(record.get('chat_messages'),list) and any(isinstance(m,dict) and 'sender' in m and ('text' in m or 'content' in m) for m in record['chat_messages']):yield 'claude',record,pointer

def text_parts(provider,msg):
    if provider=='claude' and isinstance(msg.get('text'),str):return [('text',msg['text'])]
    content=msg.get('content')
    if isinstance(content,str):return [('content',content)]
    if isinstance(content,dict):
        result=[]
        for i,p in enumerate(content.get('parts',[])):
            if isinstance(p,str):result.append(('content/parts/'+str(i),p))
            elif isinstance(p,dict) and isinstance(p.get('text'),str):result.append(('content/parts/'+str(i)+'/text',p['text']))
        return result
    if isinstance(content,list):return [('content/'+str(i)+'/text',p['text']) for i,p in enumerate(content) if isinstance(p,dict) and isinstance(p.get('text'),str)]
    return []

def ensure(c):
    c.executescript('''
    CREATE TABLE IF NOT EXISTS conversation_mapping_nodes(id TEXT PRIMARY KEY,conversation_id TEXT,provider_node_id TEXT,parent_id TEXT,child_ids TEXT,raw_json TEXT,record_pointer TEXT);
    CREATE TABLE IF NOT EXISTS message_text_parts(message_id TEXT,ordinal INTEGER,text TEXT,record_pointer TEXT,PRIMARY KEY(message_id,ordinal));
    CREATE TABLE IF NOT EXISTS conversation_attachment_refs(id TEXT PRIMARY KEY,message_id TEXT,source_id TEXT,raw_json TEXT,record_pointer TEXT,state TEXT);
    CREATE TABLE IF NOT EXISTS json_conversation_scans(source_id TEXT,source_hash TEXT,config TEXT,state TEXT,conversations INTEGER,evidence TEXT,PRIMARY KEY(source_id,source_hash,config));
    ''')

def normalize(c,sid,sha,obj,object_path):
    convs=messages=parts_count=0
    for provider,record,base in candidates(obj):
        native=record.get('id',record.get('uuid'));cid='conversation:'+key(sid,sha,provider,native,base)
        if provider=='claude':
            ids=[str(m.get('uuid',m.get('id',i))) for i,m in enumerate(record['chat_messages']) if isinstance(m,dict)]
            if len(ids)!=len(set(ids)):
                c.execute('insert or replace into exceptions values(?,?,?,?,?,?)',(key(sid,sha,base,'duplicate-message-id'),sid,'conversation_normalization','Duplicate message IDs require occurrence-aware edit normalization; raw export retained',object_path+base,'open'))
                continue
        raw=json.dumps(record,ensure_ascii=False);meta={'provider':provider,'provider_status':'inferred from structural export schema','source_sha256':sha,'object':object_path,'record_pointer':base,'verification':'verified export record; statement truth unknown','ordering':'explicit mapping edges only; missing parent unknown'}
        c.execute('insert or replace into conversations values(?,?,?,?,?)',(cid,sid,provider,base,raw))
        c.execute('insert or replace into graph_nodes values(?,?,?,?,?,?)',(cid,'knowledge','conversation',sid,json.dumps(meta),'verified'))
        occurrences=c.execute('select id,source_id,ancestry from archive_occurrences where archive_member_id=?',(sid,)).fetchall()
        for oid,drive_source,ancestry in occurrences:
            c.execute('insert or ignore into conversation_occurrences values(?,?,?,?,?,?)',(key(cid,oid),cid,drive_source,sid,oid,ancestry))
        mapping=record['mapping'] if provider=='chatgpt' else {str(m.get('uuid',m.get('id',i))):{'message':m,'parent':m.get('parent_message_uuid'),'children':None} for i,m in enumerate(record['chat_messages']) if isinstance(m,dict)}
        for node_id,node in mapping.items():
            if not isinstance(node,dict):continue
            nid='conversation-node:'+key(cid,node_id);parent=node.get('parent');children=node.get('children')
            pointer=base+'/mapping/'+str(node_id).replace('~','~0').replace('/','~1') if provider=='chatgpt' else base+'/chat_messages/'+str(next(i for i,m in enumerate(record['chat_messages']) if isinstance(m,dict) and str(m.get('uuid',m.get('id',i)))==str(node_id)))
            c.execute('insert or replace into conversation_mapping_nodes values(?,?,?,?,?,?,?)',(nid,cid,str(node_id),None if parent is None else str(parent),json.dumps(children),json.dumps(node,ensure_ascii=False),pointer))
            c.execute('insert or replace into graph_nodes values(?,?,?,?,?,?)',(nid,'knowledge','conversation_mapping_node',sid,json.dumps({'conversation_id':cid,'record_pointer':pointer}),'verified'))
            if parent is not None:
                pid='conversation-node:'+key(cid,str(parent))
                c.execute('insert or replace into graph_edges values(?,?,?,?,?,?,?,?,?,?)',(key(nid,'recorded_parent',pid),'knowledge',nid,'recorded_parent',pid,sid,pointer+'/parent','export explicit parent field',1.0,'verified'))
            msg=node.get('message')
            if not isinstance(msg,dict):continue
            mid='message:'+key(cid,node_id,msg.get('id',msg.get('uuid')));p=pointer+'/message' if provider=='chatgpt' else pointer
            pieces=text_parts(provider,msg);role=msg.get('author',{}).get('role') if isinstance(msg.get('author'),dict) else msg.get('sender')
            parents=[] if parent is None else ['conversation-node:'+key(cid,str(parent))]
            c.execute('insert or replace into messages values(?,?,?,?,?,?,?,?)',(mid,cid,str(msg.get('id',msg.get('uuid',node_id))),json.dumps(parents),role or 'unknown',pieces[0][1] if len(pieces)==1 else None,json.dumps(msg,ensure_ascii=False),p))
            c.execute('insert or replace into graph_nodes values(?,?,?,?,?,?)',(mid,'knowledge','message',sid,json.dumps({'conversation_id':cid,'mapping_node':nid,'role':role or 'unknown','record_pointer':p,'text_parts':len(pieces)}),'verified'))
            c.execute('insert or replace into graph_edges values(?,?,?,?,?,?,?,?,?,?)',(key(cid,'contains',mid),'knowledge',cid,'contains',mid,sid,p,'exact JSON export record',1.0,'verified'))
            for ordinal,(suffix,text) in enumerate(pieces):
                pp=p+'/'+suffix;c.execute('insert or replace into message_text_parts values(?,?,?,?)',(mid,ordinal,text,pp))
                for offset in range(0,max(1,len(text)),6000):
                    chunk=text[offset:offset+6000];ch=hashlib.sha256(chunk.encode()).hexdigest();chunk_id=key(mid,ordinal,offset,sha,ch,'conversation-exact-parts-v1')
                    if not c.execute('select 1 from chunks where id=?',(chunk_id,)).fetchone():
                        c.execute('insert into chunks values(?,?,?,?,?,?,?,?)',(chunk_id,sid,sha,json.dumps({'conversation_id':cid,'message_id':mid,'record_pointer':pp,'character_start':offset,'character_end':offset+len(chunk)}),None,None,chunk,ch));insert_fulltext(c,chunk_id,sid,chunk)
                        c.execute('insert or ignore into tasks(id,source_id,version,operation,config,state,error) values(?,?,?,?,?,?,?)',(key(chunk_id,sha,'embed','pending-model'),sid,sha,'embed','pending-model','blocked','No approved executable embedding model verified'))
                parts_count+=1
            for field in ['create_time','update_time','created_at','updated_at']:
                value=msg.get(field)
                if value is None:continue
                normalized=None;tz='unknown'
                if isinstance(value,(float,int)) and not isinstance(value,bool) and field in ('create_time','update_time'):
                    try:normalized=datetime.datetime.fromtimestamp(value,datetime.timezone.utc).isoformat();tz='UTC'
                    except (ValueError,OverflowError,OSError):pass
                elif isinstance(value,str):
                    try:
                        d=datetime.datetime.fromisoformat(value.replace('Z','+00:00'))
                        if d.tzinfo:normalized=d.astimezone(datetime.timezone.utc).isoformat();tz=str(d.tzinfo)
                    except ValueError:pass
                c.execute('insert or replace into timestamps values(?,?,?,?,?,?,?,?,?)',(key(mid,field,value),mid,'conversation_'+field,json.dumps(value),normalized,tz,'as recorded','verified export field; not independently verified event',p+'/'+field))
            for field in ['attachments','files','metadata/attachments']:
                attachments=msg.get('metadata',{}).get('attachments') if field=='metadata/attachments' and isinstance(msg.get('metadata'),dict) else msg.get(field)
                if attachments:
                    c.execute('insert or replace into conversation_attachment_refs values(?,?,?,?,?,?)',(key(mid,field),mid,sid,json.dumps(attachments,ensure_ascii=False),p+'/'+field,'pending attachment resolution'))
            content=msg.get('content')
            if isinstance(content,dict):
                for ordinal,part in enumerate(content.get('parts',[])):
                    if isinstance(part,dict):c.execute('insert or replace into conversation_attachment_refs values(?,?,?,?,?,?)',(key(mid,'content-part',ordinal),mid,sid,json.dumps(part,ensure_ascii=False),p+'/content/parts/'+str(ordinal),'unknown non-string content part; raw preserved; attachment resolution pending'))
            messages+=1
        convs+=1
    return {'conversations':convs,'messages':messages,'text_parts':parts_count}

if __name__=='__main__':
    ap=argparse.ArgumentParser();ap.add_argument('--limit',type=int,default=200);args=ap.parse_args();c=connect();ensure(c)
    rows=c.execute("select id,path,sha256,size from archive_members where state='verified' and lower(path) like '%.json' and sha256 is not null and size<=8388608").fetchall()
    scanned=0;totals={'conversations':0,'messages':0,'text_parts':0};start=time.perf_counter()
    for sid,path,sha,size in rows:
        previous=c.execute('select state from json_conversation_scans where source_id=? and source_hash=? and config=?',(sid,sha,CONFIG)).fetchone()
        if previous:continue
        p=ROOT/'archive-objects'/sha
        if not p.exists():continue
        b=p.read_bytes()
        if hashlib.sha256(b).hexdigest()!=sha:raise RuntimeError('archive object hash mismatch '+sid)
        try:obj=json.loads(b)
        except (ValueError,UnicodeDecodeError):obj=None
        with c:
            recognized=list(candidates(obj)) if isinstance(obj,(dict,list)) else []
            if recognized:
                c.execute('insert or replace into sources(id,name,mime,kind,metadata_json,observed_at,status) values(?,?,?,?,?,?,?)',(sid,path,'application/json','archive_member',json.dumps({'archive_member_id':sid,'sha256':sha,'path':path}),now(),'indexed'))
                result=normalize(c,sid,sha,obj,str(p.relative_to(ROOT)))
                for k in totals:totals[k]+=result[k]
            else:result={'conversations':0}
            c.execute('insert into json_conversation_scans values(?,?,?,?,?,?)',(sid,sha,CONFIG,'recognized' if recognized else 'unrecognized; not proof of absence',result['conversations'],str(p.relative_to(ROOT))))
        scanned+=1
        if scanned>=args.limit:break
    with c:
        for cid,sid in c.execute("select id,source_id from conversations where provider in ('chatgpt','claude')").fetchall():
            for oid,drive_source,ancestry in c.execute('select id,source_id,ancestry from archive_occurrences where archive_member_id=?',(sid,)).fetchall():
                c.execute('insert or ignore into conversation_occurrences values(?,?,?,?,?,?)',(key(cid,oid),cid,drive_source,sid,oid,ancestry))
    print(json.dumps({'scanned_json_members':scanned,**totals,'seconds':time.perf_counter()-start}))
