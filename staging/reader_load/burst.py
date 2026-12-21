import asyncio,json,time,collections,sys
paths=["bootstrap?lang=english","cycle","markets","get-student-news?country=Global&profile=General&category=All%20Updates&lang=english&page=1","ai-briefs?lang=english&page=1&page_size=20&filter=all","intel?lang=english"]
async def test(n,mode):
    loop=asyncio.get_running_loop()
    sockets=await asyncio.gather(*(asyncio.open_connection("u49api",8000) for _ in range(n)))
    start=loop.time()
    counts=collections.Counter()
    done=[]
    cycles=set()
    def route(i):return (i%6 if mode=='mixed' else int(mode))
    for i,(reader,w) in enumerate(sockets):
        w.write(f"GET /api/v2/{paths[route(i)]} HTTP/1.1\r\nHost: u49api\r\nUser-Agent: okhttp/4.{i%4}\r\nX-Forwarded-For: 192.0.{i//250}.{i%250+1}\r\nX-Request-ID: req-{i}\r\nConnection: close\r\n\r\n".encode())
    sent=loop.time()
    async def read(i,r,w):
        k=route(i)
        try:
            data=await asyncio.wait_for(r.read(),45)
            elapsed=loop.time()-start
            h,b=data.split(b"\r\n\r\n",1)
            if not h.startswith(b"HTTP/1.1 200"):raise ValueError(h[:25])
            d=json.loads(b)
            if n<10:print(k,list(d)[:12],len(b),d.get('cycle_id'))
            if d.get("status")=="error" or not (d.get("digest",{}).get("top_stories") if k==0 else d.get("cycle_id" if k==1 else "quotes" if k==2 else "articles")):raise ValueError("empty")
            if k in (0,1,5):cycles.add(d.get('cycle_id'))
            done.append(elapsed)
        except Exception as e: counts[(k,type(e).__name__,str(e)[:40])]+=1
        finally:w.close()
    await asyncio.gather(*(read(i,*pair) for i,pair in enumerate(sockets)))
    done.sort()
    print(mode,n,'dispatch_ms',round((sent-start)*1000),'ok',len(done),'errors',counts,'p50/p95/p99/max ms',[round(done[int(len(done)*p)-1]*1000) for p in (.5,.95,.99,1)] if done else [],'cycles',cycles,flush=True)
    assert len(done)==n and len(cycles)<=1
async def main():
    for spec in sys.argv[1:] or ["1000:mixed"]:
        n,m=spec.split(':')
        assert 1<=int(n)<=1000
        await test(int(n),m)
asyncio.run(main())