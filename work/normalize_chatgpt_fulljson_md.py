"""Gap 2b (fulljson) — normalize the 266 parsed ChatGPT full.json MDs into conversations/messages,
adapted from the archive's own normalize_conversations.py (WhatsApp).

Same table shapes, same key() id conventions, same stage_cache idempotency:
  conversations / messages / graph_nodes / graph_edges / timestamps / stage_cache.

MD format (written by chat-ingest/parse_chatgpt_fulljson.py from full.json chat_messages):
  header: '# <title>', '- source:', '- id: <uuid>', '- created: <date>  updated: <date>',
          '- messages: <n> (user: <m>)', then '---'
  turns:  '**Zack**:', '**Assistant**:', '**<role>**:', each followed by the body,
          turns separated by '---' lines.
Roles map to export roles (user/assistant/tool), matching
normalize_json_conversations.py — the canonical ChatGPT path.

Known loss vs raw JSON (recorded on every conversation record):
  parse_chatgpt_fulljson.py renders body = message["text"] (what the user saw;
  joined content[].text parts differ on 1,770/4,881 messages), sorts turns by
  created_at, does NOT reconstruct parent_message_uuid chains, and does not
  separately render tool_use/tool_result/thinking/token_budget/flag parts
  (their visible rendering is inside message["text"] where rendered).
  Attachments' extracted_content is appended under [attachment N] markers;
  files appear as [file: ...] lines. Branch model is 'linear MD export'.
  Raw full.json remains the full-fidelity source.

Verification gate: parsed turn count per file must equal INDEX.jsonl msgs for
all 266 files; any mismatch is reported, not silently ingested.
"""
import re, json, pathlib, hashlib, time
from catalogue import ROOT, connect, key, now

CHAT = pathlib.Path('/home/hatch/workspace/chat-ingest/chatgpt-fulljson')
TURN = re.compile(r'^---\n\n\*\*([^*]+)\*\*:\n\n', re.M)
HEADER_ID = re.compile(r'^- id: (\S+)\s*$', re.M)
HEADER_DATES = re.compile(r'^- created: (\S+)\s+updated: (\S+)\s*$', re.M)
HEADER_MSGS = re.compile(r'^- messages: (\d+) \(user: (\d+)\)\s*$', re.M)
ROLEMAP = {'Zack': 'user', 'Assistant': 'assistant'}


def parse(text):
    """Return (header_dict, turns) where turns are (role_label, body, line_start, line_end)."""
    header = {'id': (HEADER_ID.search(text) or [None, None])[1],
              'created': (HEADER_DATES.search(text) or [None, None, None])[1],
              'updated': (HEADER_DATES.search(text) or [None, None, None])[2],
              'msgs': int((HEADER_MSGS.search(text) or [None, '0'])[1])}
    # The writer always ends the file with '---\n\n'; strip it so the last body is clean.
    body_text = text[:-len('---\n\n')] if text.endswith('---\n\n') else text
    marks = list(TURN.finditer(body_text))
    line_starts = [0]
    for i, ch in enumerate(body_text):
        if ch == '\n':
            line_starts.append(i + 1)
    import bisect

    def line_of(pos):
        return bisect.bisect_right(line_starts, pos)

    turns = []
    for i, m in enumerate(marks):
        start = m.end()
        end = marks[i + 1].start() if i + 1 < len(marks) else len(body_text)
        turns.append((m.group(1), body_text[start:end].strip(),
                      line_of(start), line_of(end)))
    return header, turns


if __name__ == '__main__':
    c = connect()
    config = hashlib.sha256(pathlib.Path(__file__).read_bytes()).hexdigest()
    rows = [json.loads(line) for line in open(CHAT / 'INDEX.jsonl')]
    started_clock = time.perf_counter()
    conv_count = msg_count = skipped = 0
    mismatches, missing_sources = [], []
    role_counts = {}
    for row in rows:
        f = CHAT / row['file']
        b = f.read_bytes()
        sha = hashlib.sha256(b).hexdigest()
        sid = key('chatgpt-md', row['id'], row['file'], sha)
        if c.execute('select 1 from sources where id=?', (sid,)).fetchone() is None:
            missing_sources.append(row['file'])
            continue
        cache_id = key(sid, sha, 'chatgpt_md_normalization', config)
        if c.execute('select 1 from stage_cache where id=?', (cache_id,)).fetchone():
            skipped += 1
            continue
        text = b.decode('utf-8')
        header, turns = parse(text)
        if len(turns) != row['msgs'] or header['id'] != row['id']:
            mismatches.append({'file': row['file'], 'index_msgs': row['msgs'],
                               'parsed_turns': len(turns), 'header_id_match': header['id'] == row['id']})
            continue
        cid = 'conversation:' + key('chatgpt', row['id'], sha)
        record = {'provider': 'chatgpt', 'chatgpt_conversation_id': row['id'],
                  'title': row['title'], 'file': row['file'], 'sha256': sha,
                  'created': row['created'], 'updated': row['updated'],
                  'branch_model': 'linear MD export; parent_message_uuid chains not reconstructed by parse_chatgpt_fulljson.py (created_at sort); tool_use/tool_result/thinking parts not separately rendered; body = message[text]'}
        with c:
            c.execute('insert or replace into conversations values(?,?,?,?,?)',
                      (cid, sid, 'chatgpt', json.dumps({'line_start': 1, 'line_end': len(text.splitlines())}), json.dumps(record)))
            c.execute('delete from messages where conversation_id=?', (cid,))
            previous = None
            for i, (label, body, ls, le) in enumerate(turns):
                role = ROLEMAP.get(label, label)
                role_counts[role] = role_counts.get(role, 0) + 1
                msgid = 'message:' + key(cid, i, ls, body)
                raw = {'sender_label': label, 'role': role, 'source_sha256': sha,
                       'record_pointer': {'line_start': ls, 'line_end': le}}
                parents = [] if previous is None else [previous]
                c.execute('insert into messages values(?,?,?,?,?,?,?,?)',
                          (msgid, cid, None, json.dumps(parents), role, body,
                           json.dumps(raw), json.dumps(raw['record_pointer'])))
                c.execute('insert or replace into graph_nodes values(?,?,?,?,?,?)',
                          (msgid, 'knowledge', 'message', sid,
                           json.dumps({'conversation_id': cid, 'role': role, 'sender_label': label,
                                       'record_pointer': raw['record_pointer']}), 'verified'))
                c.execute('insert or replace into graph_edges values(?,?,?,?,?,?,?,?,?,?)',
                          (key(cid, 'contains', msgid), 'knowledge', cid, 'contains', msgid, sid,
                           json.dumps(raw['record_pointer']),
                           'parsed ChatGPT MD export record; lossy vs raw JSON', 1.0, 'verified'))
                previous = msgid
                msg_count += 1
            c.execute('insert or replace into graph_nodes values(?,?,?,?,?,?)',
                      (cid, 'knowledge', 'conversation', sid, json.dumps(record), 'verified'))
            for kind, value in (('chatgpt_created', row['created']), ('chatgpt_updated', row['updated'])):
                if value and value != 'unknown':
                    c.execute('insert or replace into timestamps values(?,?,?,?,?,?,?,?,?)',
                              (key(cid, kind, value), cid, kind, value, None, 'UTC', 'day',
                               'verified export field; day precision only; time of day not recorded in MD',
                               row['file']))
            c.execute('insert into stage_cache values(?,?,?,?,?,?,?)',
                      (cache_id, sid, sha, config, 'chatgpt_md_normalization', now(),
                       json.dumps({'file': row['file'], 'method': 'parsed ChatGPT full.json MD export; turn-count gate vs INDEX.jsonl'})))
        conv_count += 1
    print(json.dumps({'conversations': conv_count, 'messages': msg_count,
                      'unchanged_skipped': skipped, 'role_counts': role_counts,
                      'turn_count_mismatches': mismatches, 'missing_sources': missing_sources,
                      'seconds': round(time.perf_counter() - started_clock, 1),
                      'integrity': c.execute('pragma integrity_check').fetchone()[0]}))
