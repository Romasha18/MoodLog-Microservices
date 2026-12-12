import os, sys, json, sqlite3, uuid, time, threading, csv, io
from datetime import datetime, timezone
from flask import Flask, request, jsonify, Response
import requests

SERVICE = os.getenv('SERVICE_NAME', 'gateway')
PORT = int(os.getenv('PORT', '8000'))
DB_PATH = os.getenv('DB_PATH', f'/data/{SERVICE}.db')
BROKER = os.getenv('BROKER_URL', 'http://broker:8090')
URLS = {
    'mood-entry-service': os.getenv('MOOD_URL', 'http://mood-entry-service:8001'),
    'goal-service': os.getenv('GOAL_URL', 'http://goal-service:8002'),
    'analytics-service': os.getenv('ANALYTICS_URL', 'http://analytics-service:8003'),
    'reminder-service': os.getenv('REMINDER_URL', 'http://reminder-service:8004'),
    'export-service': os.getenv('EXPORT_URL', 'http://export-service:8005'),
}
DEFAULT_USER = '11111111-1111-4111-8111-111111111111'
app = Flask(__name__)


def now(): return datetime.now(timezone.utc).isoformat()
def connect():
    os.makedirs(os.path.dirname(DB_PATH) or '.', exist_ok=True)
    c = sqlite3.connect(DB_PATH, timeout=10)
    c.row_factory = sqlite3.Row
    return c

def init_db():
    c = connect()
    if SERVICE == 'broker':
        c.executescript('''CREATE TABLE IF NOT EXISTS events(id INTEGER PRIMARY KEY AUTOINCREMENT,event_id TEXT UNIQUE,event_type TEXT,payload TEXT,occurred_at TEXT,created_at TEXT);
        CREATE TABLE IF NOT EXISTS offsets(consumer TEXT PRIMARY KEY,last_id INTEGER NOT NULL DEFAULT 0);''')
    elif SERVICE == 'mood-entry-service':
        c.executescript('''CREATE TABLE IF NOT EXISTS entries(id TEXT PRIMARY KEY,user_id TEXT,entry_date TEXT,mood INTEGER,note TEXT,version INTEGER,created_at TEXT,updated_at TEXT,UNIQUE(user_id,entry_date));
        CREATE TABLE IF NOT EXISTS idempotency(key TEXT PRIMARY KEY,response TEXT,status INTEGER);
        CREATE TABLE IF NOT EXISTS outbox(id INTEGER PRIMARY KEY AUTOINCREMENT,event_id TEXT,event_type TEXT,payload TEXT,created_at TEXT,published INTEGER DEFAULT 0);''')
    elif SERVICE == 'goal-service':
        c.executescript('''CREATE TABLE IF NOT EXISTS goals(id TEXT PRIMARY KEY,user_id TEXT,title TEXT,target_count INTEGER,current_count INTEGER DEFAULT 0,status TEXT,created_at TEXT);
        CREATE TABLE IF NOT EXISTS processed_events(event_id TEXT PRIMARY KEY); CREATE TABLE IF NOT EXISTS idempotency(key TEXT PRIMARY KEY,response TEXT,status INTEGER);''')
    elif SERVICE == 'analytics-service':
        c.executescript('''CREATE TABLE IF NOT EXISTS entry_facts(entry_id TEXT PRIMARY KEY,user_id TEXT,entry_date TEXT,mood INTEGER); CREATE TABLE IF NOT EXISTS processed_events(event_id TEXT PRIMARY KEY);''')
    elif SERVICE == 'reminder-service':
        c.executescript('''CREATE TABLE IF NOT EXISTS settings(user_id TEXT PRIMARY KEY,enabled INTEGER,local_time TEXT,timezone TEXT,channel TEXT,days TEXT,updated_at TEXT);
        CREATE TABLE IF NOT EXISTS sent(id TEXT PRIMARY KEY,user_id TEXT,reason TEXT,correlation_id TEXT,status TEXT,created_at TEXT); CREATE TABLE IF NOT EXISTS processed_events(event_id TEXT PRIMARY KEY);''')
    elif SERVICE == 'export-service':
        c.executescript('''CREATE TABLE IF NOT EXISTS jobs(id TEXT PRIMARY KEY,user_id TEXT,from_date TEXT,to_date TEXT,format TEXT,status TEXT,download_url TEXT,created_at TEXT); CREATE TABLE IF NOT EXISTS idempotency(key TEXT PRIMARY KEY,response TEXT,status INTEGER);''')
    c.commit(); c.close()


def problem(status, title, detail):
    return jsonify({'type':'about:blank','title':title,'status':status,'detail':detail,'instance':request.path,'traceId':str(uuid.uuid4())}), status, {'Content-Type':'application/problem+json'}

def user_id(): return request.headers.get('X-User-Id', DEFAULT_USER)
def publish(event_type, payload):
    event = {'eventId':str(uuid.uuid4()),'eventType':event_type,'schemaVersion':1,'occurredAt':now(),'payload':payload}
    r = requests.post(BROKER + '/publish', json=event, timeout=2)
    r.raise_for_status()
    return event

def outbox_flush():
    while True:
        try:
            c=connect(); rows=c.execute('SELECT * FROM outbox WHERE published=0 ORDER BY id LIMIT 50').fetchall(); c.close()
            for row in rows:
                ev={'eventId':row['event_id'],'eventType':row['event_type'],'schemaVersion':1,'occurredAt':row['created_at'],'payload':json.loads(row['payload'])}
                try:
                    requests.post(BROKER+'/publish',json=ev,timeout=2).raise_for_status()
                    c=connect(); c.execute('UPDATE outbox SET published=1 WHERE id=?',(row['id'],)); c.commit(); c.close()
                except Exception: pass
        except Exception: pass
        time.sleep(2)

def event_worker(consumer, handler):
    def run():
        while True:
            try:
                r=requests.get(BROKER+'/events',params={'consumer':consumer},timeout=2)
                if r.ok:
                    for ev in r.json().get('events',[]):
                        try:
                            handler(ev)
                            requests.post(BROKER+'/ack',json={'consumer':consumer,'id':ev['id']},timeout=2).raise_for_status()
                        except Exception: pass
            except Exception: pass
            time.sleep(1)
    threading.Thread(target=run,daemon=True).start()

def idempotent(key):
    if not key: return None
    c=connect(); row=c.execute('SELECT response,status FROM idempotency WHERE key=?',(key,)).fetchone(); c.close()
    if row: return jsonify(json.loads(row['response'])), row['status']
    return None

def save_idempotent(key, body, status):
    if key:
        c=connect(); c.execute('INSERT OR REPLACE INTO idempotency(key,response,status) VALUES(?,?,?)',(key,json.dumps(body),status)); c.commit(); c.close()

# ---------------- BROKER ----------------
if SERVICE == 'broker':
    @app.post('/publish')
    def broker_publish():
        ev=request.get_json(silent=True) or {}
        if not ev.get('eventId') or not ev.get('eventType') or 'payload' not in ev: return problem(400,'Invalid event','eventId, eventType and payload are required')
        c=connect(); c.execute('INSERT OR IGNORE INTO events(event_id,event_type,payload,occurred_at,created_at) VALUES(?,?,?,?,?)',(ev['eventId'],ev['eventType'],json.dumps(ev['payload']),ev.get('occurredAt',now()),now())); c.commit(); c.close()
        return jsonify({'accepted':True,'eventId':ev['eventId']}),202
    @app.get('/events')
    def broker_events():
        consumer=request.args.get('consumer','anonymous'); c=connect()
        row=c.execute('SELECT last_id FROM offsets WHERE consumer=?',(consumer,)).fetchone(); last=row['last_id'] if row else 0
        rows=c.execute('SELECT * FROM events WHERE id>? ORDER BY id LIMIT 100',(last,)).fetchall(); c.close()
        return jsonify({'events':[{'id':r['id'],'eventId':r['event_id'],'eventType':r['event_type'],'payload':json.loads(r['payload']),'occurredAt':r['occurred_at']} for r in rows]})
    @app.post('/ack')
    def broker_ack():
        d=request.get_json() or {}; c=connect(); c.execute('INSERT INTO offsets(consumer,last_id) VALUES(?,?) ON CONFLICT(consumer) DO UPDATE SET last_id=MAX(last_id,excluded.last_id)',(d.get('consumer','anonymous'),int(d.get('id',0)))); c.commit(); c.close(); return jsonify({'acknowledged':True})

# ---------------- GATEWAY ----------------
elif SERVICE == 'gateway':
    ROUTES=[('/api/v1/entries','mood-entry-service'),('/api/v1/goals','goal-service'),('/api/v1/analytics','analytics-service'),('/api/v1/reminders','reminder-service'),('/api/v1/exports','export-service')]
    @app.route('/',defaults={'path':''},methods=['GET','POST','PUT','PATCH','DELETE'])
    @app.route('/<path:path>',methods=['GET','POST','PUT','PATCH','DELETE'])
    def gateway(path):
        full='/'+path
        target=next((svc for prefix,svc in ROUTES if full.startswith(prefix)),None)
        if not target: return problem(404,'Not Found','No route is configured in API Gateway')
        url=URLS[target]+full
        try:
            resp=requests.request(request.method,url,params=request.args,data=request.get_data(),headers={k:v for k,v in request.headers if k.lower() in ['content-type','idempotency-key','x-user-id']},timeout=8)
            return Response(resp.content,status=resp.status_code,content_type=resp.headers.get('Content-Type','application/json'))
        except requests.RequestException:
            return problem(503,'Service Unavailable',f'{target} is temporarily unavailable')

# ---------------- MOOD ENTRY ----------------
elif SERVICE == 'mood-entry-service':
    @app.post('/api/v1/entries')
    def create_entry():
        d=request.get_json(silent=True) or {}; key=request.headers.get('Idempotency-Key')
        cached=idempotent(key)
        if cached: return cached
        if not key: return problem(400,'Missing Idempotency-Key','Idempotency-Key header is required')
        if not d.get('entryDate') or not isinstance(d.get('mood'),int) or not 1<=d['mood']<=5: return problem(400,'Validation error','entryDate and mood from 1 to 5 are required')
        uid=user_id(); eid=str(uuid.uuid4()); ts=now()
        body={'id':eid,'userId':uid,'entryDate':d['entryDate'],'mood':d['mood'],'note':d.get('note',''),'version':1,'createdAt':ts,'updatedAt':ts}
        c=connect()
        try:
            c.execute('INSERT INTO entries VALUES(?,?,?,?,?,?,?,?)',(eid,uid,d['entryDate'],d['mood'],d.get('note',''),1,ts,ts))
            c.execute('INSERT INTO outbox(event_id,event_type,payload,created_at) VALUES(?,?,?,?)',(str(uuid.uuid4()),'mood.entry.created',json.dumps(body),ts))
            c.commit()
        except sqlite3.IntegrityError: c.close(); return problem(409,'Conflict','An entry for this date already exists')
        c.close(); save_idempotent(key,body,201); return jsonify(body),201
    @app.get('/api/v1/entries')
    def list_entries():
        page=max(0,int(request.args.get('page',0))); size=min(100,max(1,int(request.args.get('size',20)))); uid=user_id(); c=connect()
        rows = c.execute(
            "SELECT * FROM entries "
            "WHERE user_id=? "
            "AND (?='' OR entry_date>=?) "
            "AND (?='' OR entry_date<=?) "
            "ORDER BY entry_date DESC "
            "LIMIT ? OFFSET ?",
            (
                uid,
                request.args.get('from', ''),
                request.args.get('from', ''),
                request.args.get('to', ''),
                request.args.get('to', ''),
                size,
                page * size
            )
        ).fetchall()
        total=c.execute('SELECT COUNT(*) n FROM entries WHERE user_id=?',(uid,)).fetchone()['n']; c.close()
        return jsonify({'items':[dict(id=r['id'],userId=r['user_id'],entryDate=r['entry_date'],mood=r['mood'],note=r['note'],version=r['version'],createdAt=r['created_at'],updatedAt=r['updated_at']) for r in rows],'page':page,'size':size,'totalElements':total})
    @app.get('/internal/v1/entries')
    def internal_entries():
        uid=request.args.get('userId',user_id()); c=connect(); rows=c.execute('SELECT * FROM entries WHERE user_id=? ORDER BY entry_date',(uid,)).fetchall(); c.close()
        return jsonify({'items':[dict(id=r['id'],userId=r['user_id'],entryDate=r['entry_date'],mood=r['mood'],note=r['note']) for r in rows]})
    @app.get('/api/v1/entries/<eid>')
    def get_entry(eid):
        c=connect(); r=c.execute('SELECT * FROM entries WHERE id=? AND user_id=?',(eid,user_id())).fetchone(); c.close()
        if not r: return problem(404,'Not Found','Entry not found')
        return jsonify(dict(id=r['id'],userId=r['user_id'],entryDate=r['entry_date'],mood=r['mood'],note=r['note'],version=r['version'],createdAt=r['created_at'],updatedAt=r['updated_at']))
    @app.patch('/api/v1/entries/<eid>')
    def update_entry(eid):
        d=request.get_json(silent=True) or {}; key=request.headers.get('Idempotency-Key'); cached=idempotent(key)
        if cached: return cached
        c=connect(); r=c.execute('SELECT * FROM entries WHERE id=? AND user_id=?',(eid,user_id())).fetchone()
        if not r: c.close(); return problem(404,'Not Found','Entry not found')
        mood=d.get('mood',r['mood']); note=d.get('note',r['note'])
        if not isinstance(mood,int) or not 1<=mood<=5: c.close(); return problem(400,'Validation error','mood must be from 1 to 5')
        ts=now(); c.execute('UPDATE entries SET mood=?,note=?,version=version+1,updated_at=? WHERE id=?',(mood,note,ts,eid)); body={'id':eid,'userId':r['user_id'],'entryDate':r['entry_date'],'mood':mood,'note':note,'version':r['version']+1,'createdAt':r['created_at'],'updatedAt':ts}
        c.execute('INSERT INTO outbox(event_id,event_type,payload,created_at) VALUES(?,?,?,?)',(str(uuid.uuid4()),'mood.entry.updated',json.dumps(body),ts)); c.commit(); c.close(); save_idempotent(key,body,200); return jsonify(body)
    @app.delete('/api/v1/entries/<eid>')
    def delete_entry(eid):
        c=connect(); r=c.execute('SELECT * FROM entries WHERE id=? AND user_id=?',(eid,user_id())).fetchone()
        if not r: c.close(); return problem(404,'Not Found','Entry not found')
        payload={'id':eid,'userId':r['user_id'],'entryDate':r['entry_date'],'mood':r['mood']}; ts=now(); c.execute('DELETE FROM entries WHERE id=?',(eid,)); c.execute('INSERT INTO outbox(event_id,event_type,payload,created_at) VALUES(?,?,?,?)',(str(uuid.uuid4()),'mood.entry.deleted',json.dumps(payload),ts)); c.commit(); c.close(); return '',204

# ---------------- GOAL ----------------
elif SERVICE == 'goal-service':
    def goal_event(ev):
        if ev['eventType'] not in ['mood.entry.created','mood.entry.deleted','mood.entry.updated']: return
        p=ev['payload']; c=connect()
        if c.execute('SELECT 1 FROM processed_events WHERE event_id=?',(ev['eventId'],)).fetchone(): c.close(); return
        goals=c.execute("SELECT * FROM goals WHERE user_id=? AND (status='ACTIVE' OR ?)",(p['userId'], 1 if ev['eventType']=='mood.entry.deleted' else 0)).fetchall()
        for g in goals:
            if ev['eventType']=='mood.entry.created': count=g['current_count']+1
            elif ev['eventType']=='mood.entry.deleted': count=max(0,g['current_count']-1)
            else: count=g['current_count']
            status='COMPLETED' if count>=g['target_count'] else 'ACTIVE'
            c.execute('UPDATE goals SET current_count=?,status=? WHERE id=?',(count,status,g['id']))
            if status=='COMPLETED' and g['status']!='COMPLETED':
                try: publish('goal.completed',{'goalId':g['id'],'userId':g['user_id'],'title':g['title']})
                except Exception: pass
        c.execute('INSERT INTO processed_events(event_id) VALUES(?)',(ev['eventId'],)); c.commit(); c.close()
    @app.post('/api/v1/goals')
    def create_goal():
        d=request.get_json(silent=True) or {}; key=request.headers.get('Idempotency-Key'); cached=idempotent(key)
        if cached:return cached
        if not key:return problem(400,'Missing Idempotency-Key','Idempotency-Key header is required')
        if not d.get('title') or not isinstance(d.get('targetCount'),int) or d['targetCount']<1:return problem(422,'Validation error','title and positive targetCount are required')
        body={'id':str(uuid.uuid4()),'userId':user_id(),'title':d['title'],'targetCount':d['targetCount'],'currentCount':0,'status':'ACTIVE','createdAt':now()}; c=connect(); c.execute('INSERT INTO goals VALUES(?,?,?,?,?,?,?)',(body['id'],body['userId'],body['title'],body['targetCount'],0,'ACTIVE',body['createdAt'])); c.commit(); c.close(); save_idempotent(key,body,201); return jsonify(body),201
    @app.get('/api/v1/goals')
    def list_goals():
        c=connect(); rows=c.execute('SELECT * FROM goals WHERE user_id=? ORDER BY created_at DESC',(user_id(),)).fetchall(); c.close(); return jsonify({'items':[dict(id=r['id'],userId=r['user_id'],title=r['title'],targetCount=r['target_count'],currentCount=r['current_count'],status=r['status'],createdAt=r['created_at']) for r in rows]})
    @app.get('/internal/v1/goals/active')
    def active_goals():
        c=connect(); rows=c.execute("SELECT * FROM goals WHERE user_id=? AND status='ACTIVE'",(request.args.get('userId',user_id()),)).fetchall(); c.close(); return jsonify({'items':[dict(id=r['id'],title=r['title'],targetCount=r['target_count'],currentCount=r['current_count']) for r in rows]})
    @app.get('/api/v1/goals/<gid>')
    def get_goal(gid):
        c=connect(); r=c.execute('SELECT * FROM goals WHERE id=? AND user_id=?',(gid,user_id())).fetchone(); c.close()
        if not r:return problem(404,'Not Found','Goal not found')
        return jsonify(dict(id=r['id'],userId=r['user_id'],title=r['title'],targetCount=r['target_count'],currentCount=r['current_count'],status=r['status']))

# ---------------- ANALYTICS ----------------
elif SERVICE == 'analytics-service':
    def analytics_event(ev):
        if ev['eventType'] not in ['mood.entry.created','mood.entry.updated','mood.entry.deleted']:return
        p=ev['payload']; c=connect()
        if c.execute('SELECT 1 FROM processed_events WHERE event_id=?',(ev['eventId'],)).fetchone():c.close();return
        if ev['eventType']=='mood.entry.deleted': c.execute('DELETE FROM entry_facts WHERE entry_id=?',(p['id'],))
        else: c.execute('INSERT INTO entry_facts VALUES(?,?,?,?) ON CONFLICT(entry_id) DO UPDATE SET mood=excluded.mood,entry_date=excluded.entry_date',(p['id'],p['userId'],p['entryDate'],p['mood']))
        c.execute('INSERT INTO processed_events VALUES(?)',(ev['eventId'],)); c.commit(); c.close()
    @app.get('/api/v1/analytics/summary')
    def summary():
        uid=user_id(); start=request.args.get('from'); end=request.args.get('to')
        # Synchronous service-to-service call: analytics obtains source entries from mood-entry.
        try:
            r=requests.get(URLS['mood-entry-service']+'/internal/v1/entries',params={'userId':uid,'from':start or '', 'to':end or ''},timeout=3); r.raise_for_status(); items=r.json().get('items',[])
        except Exception: return problem(503,'Dependency unavailable','mood-entry-service did not respond')
        moods=[x['mood'] for x in items if (not start or x['entryDate']>=start) and (not end or x['entryDate']<=end)]
        return jsonify({'from':start,'to':end,'entriesCount':len(moods),'averageMood':round(sum(moods)/len(moods),2) if moods else None,'generatedAt':now(),'dataFreshnessAt':now()})
    @app.get('/api/v1/analytics/distribution')
    def distribution():
        uid=user_id(); c=connect(); rows=c.execute('SELECT mood,COUNT(*) n FROM entry_facts WHERE user_id=? GROUP BY mood',(uid,)).fetchall(); c.close(); counts={r['mood']:r['n'] for r in rows}; return jsonify({'items':[{'mood':i,'count':counts.get(i,0)} for i in range(1,6)]})
    @app.get('/internal/v1/analytics/summary')
    def internal_summary(): return summary()

# ---------------- REMINDER ----------------
elif SERVICE == 'reminder-service':
    def reminder_event(ev):
        if ev['eventType']!='goal.completed':return
        p=ev['payload']; c=connect()
        if c.execute('SELECT 1 FROM processed_events WHERE event_id=?',(ev['eventId'],)).fetchone():c.close();return
        c.execute('INSERT INTO sent VALUES(?,?,?,?,?,?)',(str(uuid.uuid4()),p['userId'],'GOAL_COMPLETED',ev['eventId'],'SENT',now())); c.execute('INSERT INTO processed_events VALUES(?)',(ev['eventId'],)); c.commit(); c.close()
    @app.get('/api/v1/reminders/settings')
    def get_settings():
        c=connect(); r=c.execute('SELECT * FROM settings WHERE user_id=?',(user_id(),)).fetchone(); c.close()
        if not r:return jsonify({'enabled':False,'localTime':'20:30','timezone':'Europe/Moscow','channel':'PUSH','daysOfWeek':[1,2,3,4,5,6,7]})
        return jsonify({'enabled':bool(r['enabled']),'localTime':r['local_time'],'timezone':r['timezone'],'channel':r['channel'],'daysOfWeek':json.loads(r['days'])})
    @app.put('/api/v1/reminders/settings')
    def put_settings():
        d=request.get_json(silent=True) or {}; key=request.headers.get('Idempotency-Key')
        if not key:return problem(400,'Missing Idempotency-Key','Idempotency-Key header is required')
        if not all(k in d for k in ['enabled','localTime','timezone','channel']) or d['channel'] not in ['PUSH','EMAIL']:return problem(400,'Validation error','enabled, localTime, timezone and channel are required')
        c=connect(); c.execute('INSERT INTO settings VALUES(?,?,?,?,?,?,?) ON CONFLICT(user_id) DO UPDATE SET enabled=excluded.enabled,local_time=excluded.local_time,timezone=excluded.timezone,channel=excluded.channel,days=excluded.days,updated_at=excluded.updated_at',(user_id(),int(d['enabled']),d['localTime'],d['timezone'],d['channel'],json.dumps(d.get('daysOfWeek',[1,2,3,4,5,6,7])),now())); c.commit(); c.close(); return jsonify({**d,'updatedAt':now()})
    @app.post('/internal/v1/reminders/send')
    def send_reminder():
        d=request.get_json(silent=True) or {}; key=request.headers.get('Idempotency-Key') or d.get('correlationId')
        c=connect(); exists=c.execute('SELECT 1 FROM sent WHERE correlation_id=?',(key,)).fetchone()
        if exists:c.close();return problem(409,'Conflict','Reminder already sent')
        c.execute('INSERT INTO sent VALUES(?,?,?,?,?,?)',(str(uuid.uuid4()),d.get('userId'),d.get('reason'),key,'SENT',now())); c.commit(); c.close(); return jsonify({'accepted':True}),202

# ---------------- EXPORT ----------------
elif SERVICE == 'export-service':
    @app.post('/api/v1/exports')
    def create_export():
        d=request.get_json(silent=True) or {}; key=request.headers.get('Idempotency-Key'); cached=idempotent(key)
        if cached:return cached
        if not key:return problem(400,'Missing Idempotency-Key','Idempotency-Key header is required')
        if not d.get('from') or not d.get('to') or d.get('format') not in ['CSV','JSON']:return problem(400,'Validation error','from, to and format CSV or JSON are required')
        uid=user_id()
        # Two synchronous service-to-service interactions for export data.
        try:
            entries=requests.get(URLS['mood-entry-service']+'/internal/v1/entries',params={'userId':uid},timeout=3); entries.raise_for_status()
            analytics=requests.get(URLS['analytics-service']+'/internal/v1/analytics/summary',params={'from':d['from'],'to':d['to']},headers={'X-User-Id':uid},timeout=4); analytics.raise_for_status()
        except Exception:return problem(503,'Dependency unavailable','Could not collect data from dependent services')
        items=[x for x in entries.json().get('items',[]) if d['from']<=x['entryDate']<=d['to']]
        jobid=str(uuid.uuid4()); ts=now(); body={'id':jobid,'status':'COMPLETED','expiresAt':ts,'createdAt':ts}
        c=connect(); c.execute('INSERT INTO jobs VALUES(?,?,?,?,?,?,?,?)',(jobid,uid,d['from'],d['to'],d['format'],'COMPLETED',None,ts)); c.commit(); c.close(); save_idempotent(key,body,202); return jsonify(body),202
    @app.get('/api/v1/exports/<jid>')
    def export_status(jid):
        c=connect(); r=c.execute('SELECT * FROM jobs WHERE id=? AND user_id=?',(jid,user_id())).fetchone(); c.close()
        if not r:return problem(404,'Not Found','Export job not found')
        return jsonify({'id':r['id'],'status':r['status'],'downloadUrl':r['download_url'],'createdAt':r['created_at']})

@app.errorhandler(404)
def handle_404(_error): return problem(404,'Not Found','The requested endpoint does not exist')

@app.errorhandler(500)
def handle_500(_error): return problem(500,'Internal Server Error','An unexpected service error occurred')

@app.get('/health')
def health(): return jsonify({'service':SERVICE,'status':'UP'})

if __name__ == '__main__':
    init_db()
    if SERVICE == 'mood-entry-service': threading.Thread(target=outbox_flush,daemon=True).start()
    if SERVICE == 'goal-service': event_worker('goal-service',goal_event)
    if SERVICE == 'analytics-service': event_worker('analytics-service',analytics_event)
    if SERVICE == 'reminder-service': event_worker('reminder-service',reminder_event)
    app.run(host='0.0.0.0',port=PORT,debug=False,threaded=True)
