# Local reader staging

Run from the backend directory in PowerShell. Use an empty, isolated network and disposable databases only. The names below are reserved for this test. Stop if any already exist, except for the cached u49runtime and u49stage images. Check each step before continuing.

The local u49runtime image contains the Python 3.12 reader dependencies. It omits heavy ML packages. The app image uses the current local code, one Uvicorn worker and no scheduler. No production environment files or external APIs are required. Never pass real credentials. The test password is disposable. The load generator targets only u49api.

```powershell
docker --context desktop-linux network create --internal uniarc-stage49
docker --context desktop-linux run -d --name u49pg --network uniarc-stage49 --tmpfs /var/lib/postgresql/data -e POSTGRES_PASSWORD=local49stage pgvector/pgvector:pg15
docker --context desktop-linux run -d --name u49redis --network uniarc-stage49 --tmpfs /data redis:7-alpine
@'
FROM u49runtime
WORKDIR /app
COPY main.py seed_newspapers.py ./
COPY src/ src/
COPY web/ web/
CMD ["python","-m","uvicorn","main:app","--lifespan","off","--host","0.0.0.0","--port","8000","--backlog","4096","--no-access-log"]
'@ | docker --context desktop-linux build --progress=quiet -t u49stage -f - .
Get-Content staging/reader_load/seed.py -Raw | docker --context desktop-linux run --rm -i --network uniarc-stage49 -e DATABASE_URL=postgresql://postgres:local49stage@u49pg/postgres -e REDIS_URL=redis://u49redis:6379/0 -e ADMIN_JWT_SECRET=stage-only-49-local-fixture-not-used-elsewhere -e DISABLE_SBERT=true -e PYTHON_DOTENV_DISABLED=1 u49stage python -
docker --context desktop-linux run -d --name u49api --network uniarc-stage49 -e DATABASE_URL=postgresql://postgres:local49stage@u49pg/postgres -e REDIS_URL=redis://u49redis:6379/0 -e ADMIN_JWT_SECRET=stage-only-49-local-fixture-not-used-elsewhere -e DISABLE_SBERT=true -e PYTHON_DOTENV_DISABLED=1 u49stage; Start-Sleep 5; docker --context desktop-linux logs --tail 8 u49api
Start-Sleep 4

```

The first seed creates 500 articles. The second publishes another edition with story 11 first. The burst driver preconnects all sockets, sends one request per connection, validates JSON and measures completion from the start of dispatch. Modes 0 through 5 select Home, cycle, Markets, Students, AI Briefs and Intel. The browsing driver uses 1,000 persistent connections with 12 reads each and staggered pauses. It checks the new lead story and a single edition across cycle-bearing routes. HTTP timings include local client overhead and exclude connection setup.

Remove only the disposable resources created by this run after checking their names.

```powershell
docker --context desktop-linux rm -fv u49api u49pg u49redis
docker --context desktop-linux network rm uniarc-stage49
```
