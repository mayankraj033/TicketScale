"""Integration checks and concurrent load test against your own local TicketScale deployment."""
import argparse, concurrent.futures, json, time, urllib.request, urllib.error, uuid, statistics
p=argparse.ArgumentParser(); p.add_argument('--attempts',type=int,default=1000);p.add_argument('--workers',type=int,default=100);p.add_argument('--base',default='http://localhost:8080');a=p.parse_args();base=a.base.rstrip('/')+'/api'
def request(path, body=None, token=None, key=None):
    headers={}
    if token: headers['Authorization']='Bearer '+token
    if key: headers['Idempotency-Key']=key
    if body is not None: headers['Content-Type']='application/json'
    req=urllib.request.Request(base+path,data=None if body is None else json.dumps(body).encode(),headers=headers)
    try:
        with urllib.request.urlopen(req,timeout=45) as r: return r.status,json.loads(r.read())
    except urllib.error.HTTPError as e:
        try: return e.code,json.loads(e.read())
        except ValueError: return e.code,{}
def session():
    code,b=request('/session',{}); assert code==200,(code,b);return b['token']
for i in range(90):
    try:
        code, listings=request('/events')
        if code==200 and listings:break
    except OSError:pass
    time.sleep(2)
else:raise RuntimeError('Backend did not become ready')
event=listings[0]['event']['id'];code,seats=request('/events/'+event+'/seats');available=[s['id'] for s in seats if s['state']=='AVAILABLE'];assert len(available)>=3,'Need three free seats'
owner=session();other=session();key=uuid.uuid4().hex;body={'event':event,'seats':available[:2]}
assert request('/holds',body,None,key)[0]==401
code,h=request('/holds',body,owner,key);assert code==200,(code,h)
assert request('/holds',body,owner,key)[1]['id']==h['id']
assert request('/holds/'+h['id'],token=other)[0]==404
assert request('/holds/'+h['id']+'/confirm',{'result':'failure'},owner)[0]==402
assert request('/holds/'+h['id']+'/cancel',{},owner)[1]['status']=='CANCELLED'
seat=available[2];body={'event':event,'seats':[seat]}
def contender(_):
    tok=session();start=time.perf_counter();status,h=request('/holds',body,tok,uuid.uuid4().hex);return status,h,tok,(time.perf_counter()-start)*1000
with concurrent.futures.ThreadPoolExecutor(max_workers=a.workers) as ex:results=list(ex.map(contender,range(a.attempts)))
winners=[r for r in results if r[0]==200];conflicts=sum(r[0]==409 for r in results);assert len(winners)==1 and conflicts==a.attempts-1,{'winners':len(winners),'conflicts':conflicts,'status_counts':{s:sum(x[0]==s for x in results) for s in set(x[0] for x in results)}}
_,h,tok,_=winners[0];path='/holds/'+h['id']+'/confirm';assert request(path,{'result':'success'},tok)[1]['status']=='BOOKED';assert request(path,{'result':'success'},tok)[1]['status']=='BOOKED'
for i in range(40):
    code,stats=request('/stats');confirmed=next((x['count'] for x in stats['activity'] if x['type']=='BOOKING_CONFIRMED'),0)
    if code==200 and any(x['type']=='BOOKING_CONFIRMED' and x['event']==event for x in stats['recent']) and stats['pendingEvents']==0:break
    time.sleep(1)
else:raise AssertionError('Kafka projection/outbox did not catch up')
lat=sorted(x[3] for x in results);print(json.dumps({'attempts':a.attempts,'max_client_workers':a.workers,'successful_holds':len(winners),'expected_conflicts':conflicts,'duplicate_bookings':len(winners)-1,'p95_hold_ms':round(lat[max(0,int(len(lat)*.95+.999)-1)],2),'mean_hold_ms':round(statistics.mean(lat),2),'kafka_projection':'observed','checks':'passed'},indent=2))
