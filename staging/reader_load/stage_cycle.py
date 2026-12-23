import asyncio,json,time,collections,sys,os,jwt
from time import perf_counter as clock
paths=["bootstrap?lang=english","cycle","markets","get-student-news?country=Global&profile=General&category=All%20Updates&lang=english&page=1","ai-briefs?lang=english&page=1&page_size=20&filter=all","intel?lang=english"]
paths+=["retention/status","retention/save","retention/saved-articles","retention/history","retention/history/"]
def token(i):
    return jwt.encode(dict(uid=f"load-{i}",exp=int(time.time())+3600,aud="isolated-stage"),os.environ['TEST_SECRET'],algorithm='HS256')
async def ask(pair,i,k,article,auth,final=False):
    r,w=pair
    body=json.dumps(dict(article_id=str(article),firebase_uid=f'load-{i}',title='Fixture',image='https://example.invalid/image.jpg',url='https://example.invalid/story',summary='Offline')) if k in (7,9) else ''
    head=f'Authorization: Bearer {auth}\r\n' if k>=6 else ''
    if body:head+=f'Content-Type: application/json\r\nContent-Length: {len(body)}\r\n'
    path=paths[k]+(f'load-{i}' if k==10 else '')
    path="/api/v2/"+path
    if k in (7,8,9):path=path.replace('/api/v2/retention/','/api/retention/')
    if k==10:path='/api/user/read-history'
    if k in (8,10):path+=f'?uid=load-{i}'
    method='POST' if body else 'GET'
    w.write(f"{method} {path} HTTP/1.1\r\nHost: web\r\nUser-Agent: okhttp/4.{i%4}\r\nX-Forwarded-For: 192.0.{i//250}.{i%250+1}\r\n{head}\r\n{body}".encode())
    h=await r.readuntil(b"\r\n\r\n")
    assert h.startswith(b'HTTP/1.1 200'),h[:24]
    length=int(h.lower().split(b'content-length: ')[1].split(b'\r')[0])
    d=json.loads(await r.readexactly(length))
    if k>=6:assert b'private' in h
    if k==0:
        ids={int(a["id"]) for a in d["digest"]["top_stories"]}
        assert ids
        if final:assert ids-first_ids,"Old Home content"
    elif k==1:assert d["cycle_id"]
    elif k==2:assert d["quotes"]
    elif k in (3,4,5):assert d["articles"]
    elif k in (6,7,9):assert d["status"] in ("success","already_saved")
    elif k in (8,10):
        ids={a["id"] for a in (d if k==10 else d["articles"])}
        assert article in ids,("missing",article)
        assert all((j-1-i)%500<100 for j in ids),"wrong owner"
    return d.get('cycle_id') if k in (0,1,3,5) else None
def stats(a):
    a=sorted(a)
    return [len(a)]+[round(1000*a[int((len(a)-1)*p)]) for p in (.5,.95,.99,1)] if a else [0]

async def soak(duration):
    import random
    from datetime import datetime
    from src.database.models import SessionLocal,DailyDigest,engine
    from src.utils.redis_cache import redis_cache
    if engine.url.host!="postgres" or os.getenv("UNIARC_ISOLATED_TEST")!="1":
        raise RuntimeError("Isolated Docker test only")
    def edition():
        with SessionLocal() as db:
            row=db.query(DailyDigest).filter_by(is_published=True).order_by(DailyDigest.date.desc()).first()
            return row.date.isoformat(),{int(a["id"]) for a in row.content_json["top_stories"]}
    async def quote():
        await redis_cache.set("market:v2",dict(quotes=[dict(symbol="BTC-USD",time=int(time.time()),name="Bitcoin",price=100,change=1,currency="USD")],source="fixture"),ttl=1800)
    await quote()
    for attempt in range(180):
        initial,initial_ids=await asyncio.to_thread(edition)
        if max(initial_ids)>500:break
        await asyncio.sleep(1)
    else:raise RuntimeError("No first scheduled publication")
    global first_ids
    first_ids=initial_ids
    sockets=await asyncio.gather(*(asyncio.open_connection("web",8000) for _ in range(1000)))
    tokens=[token(i) for i in range(1000)]
    series=[[] for _ in paths]
    bad=collections.Counter()
    final_seen=set()
    final_times=[]
    active=[0]*1000
    observed=set()
    old=[0]*1000
    ready=asyncio.Event()
    t=clock()
    print('START',datetime.utcnow().isoformat(),duration,initial,flush=True)
    async def news():
        nonlocal latest
        await asyncio.sleep(duration/2)
        await quote()
        await asyncio.sleep(max(0,t+duration-clock()))
        for attempt in range(60):
            latest,new_ids=await asyncio.to_thread(edition)
            if latest!=initial:break
            await asyncio.sleep(0.25)
        assert latest!=initial and new_ids-initial_ids,"Scheduled edition did not change"
        print("NEW",latest,"new top IDs",len(new_ids-initial_ids))
        print('ROLLOVER',round(clock()-t,2),flush=True)
        ready.set()
    slow=collections.Counter()
    async def client(i):
        pair=sockets[i]
        rng=random.Random(i)
        saved=read=i%500+1
        async def query(k,article,final=False):
            nonlocal pair
            begin=clock()
            try:
                cycle=await asyncio.wait_for(ask(pair,i,k,article,tokens[i],final),20)
                if final:
                    assert cycle==latest,(cycle,latest)
                elif cycle:
                    if cycle==initial:old[i]+=1
                    else:observed.add(cycle)
                elapsed=clock()-begin
                if k in (7,8) and elapsed>=10:slow[k]+=1
                series[k].append(elapsed)
                active[i]+=1
                return True
            except Exception as e:
                bad[(k,type(e).__name__,str(e)[:55])]+=1
                pair[1].close()
                pair=await asyncio.open_connection("web",8000)
                return False
        await query(0,saved)
        await asyncio.sleep(rng.random()*6)
        order=[6,1,3,9,4,10,5,7,8,0,2,1,0,3,1,5,4,0,1,0]
        j=0
        while clock()<t+duration:
            k=order[j%len(order)]
            if k in (7,9):
                article=(i+30+(j//len(order))%80)%500+1
                if k==7:saved=article
                else:read=article
            await query(k,read if k in (9,10) else saved)
            j+=1
            await asyncio.sleep(min(rng.uniform(4,9),max(0,t+duration-clock())))
        # Publication can take longer than the server's idle timeout.
        # Measure reconnection and both reads. Do not retry failures.
        pair[1].close()
        await ready.wait()
        start=clock()
        pair=await asyncio.open_connection("web",8000)
        if await query(1,saved,True) and await query(0,saved,True):
            final_seen.add(i)
            final_times.append(clock()-start)
        pair[1].close()
    latest=None
    async def monitor():
        while not ready.is_set():
            try:await asyncio.wait_for(ready.wait(),60)
            except asyncio.TimeoutError:
                print('WATCH',round(clock()-t),stats([s for bucket in series for s in bucket]),'per-user',min(active),max(active),'errors',bad.most_common(3),flush=True)
    await asyncio.gather(news(),monitor(),*(client(i) for i in range(1000)))
    print('SAVED over ten seconds',slow)
    print('RESULT',round(clock()-t,2),'readers',len(final_seen),'old',sum(bool(x) for x in old),'each',min(active),max(active),'rollover',stats(final_times),'errors',bad)
    for k,a in enumerate(series):print(k,stats(a))
    print('ALL',stats([s for bucket in series for s in bucket]),flush=True)
    # A warm scheduler can publish sooner than its initial cold start.
    # Check the actual published identifier instead of guessing from client time.
    assert observed <= {latest}, observed
    assert len(final_seen)==1000 and not bad and not slow and latest!=initial and min(old)>0
asyncio.run(soak(900))
