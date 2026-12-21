import asyncio,json,time,collections,sys
paths=["bootstrap?lang=english","cycle","markets","get-student-news?country=Global&profile=General&category=All%20Updates&lang=english&page=1","ai-briefs?lang=english&page=1&page_size=20&filter=all","intel?lang=english"]
async def main():
    clock=time.perf_counter
    sockets=await asyncio.gather(*(asyncio.open_connection("u49api",8000) for _ in range(1000)))
    start=clock()
    times=[]
    errors=collections.Counter()
    cycles=set()
    async def client(i,r,w):
        try:
            for j in range(12):
                k=(i+j)%6
                before=clock()
                w.write(f"GET /api/v2/{paths[k]} HTTP/1.1\r\nHost: u49api\r\nUser-Agent: okhttp/4.{i%4}\r\nX-Forwarded-For: 192.0.{i//250}.{i%250+1}\r\nX-Request-ID: req-{i}-{j}\r\n\r\n".encode())
                h=await asyncio.wait_for(r.readuntil(b"\r\n\r\n"),20)
                assert h.startswith(b"HTTP/1.1 200"),h[:20]
                length=int(h.lower().split(b"content-length: ")[1].split(b"\r")[0])
                d=json.loads(await asyncio.wait_for(r.readexactly(length),10))
                if k==0:assert str(d["digest"]["top_stories"][0]["id"])=="11"
                elif k==1:assert d["cycle_id"]
                elif k==2:assert d["quotes"]
                else:assert d["articles"]
                if k in (0,1,3,5):cycles.add(d["cycle_id"])
                times.append(clock()-before)
                if j<11:await asyncio.sleep(0.55+(i%90)/100)
        except Exception as e:errors[(k,type(e).__name__,str(e)[:32])]+=1
        finally:w.close()
    await asyncio.gather(*(client(i,*pair) for i,pair in enumerate(sockets)))
    times.sort()
    print("seconds",clock()-start,"passed",len(times),"errors",errors,"cycle",cycles,"p50/95/99/max",[round(1000*times[int(len(times)*p)-1]) for p in (.5,.95,.99,1)] if times else [])
    assert len(times)==12000 and len(cycles)==1
asyncio.run(main())