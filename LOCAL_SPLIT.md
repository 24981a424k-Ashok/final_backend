# Local split backend

Use compose.local.yaml in the backend root. This starts a single Uvicorn
parent with three web workers, one independent APScheduler process,
PostgreSQL and Redis. Only the web service binds a host port, by default
127.0.0.1 on port 8000. The database and shared application data use local
named volumes. The split stack has its own database. It does not import
data, API keys or service credentials from the old .env.

Store the two random local secrets outside the repository in
%LOCALAPPDATA%\UNIARC\split.env. Keep the file private.
Keep the existing database password when reusing the PostgreSQL volume.
For another laptop, create a private file with independent 32-byte random
hex values for UNIARC_DB_PASSWORD and UNIARC_ADMIN_SECRET. Avoid printing
the expanded Compose config because it contains secrets.

From PowerShell in the backend directory, the normal local startup is

```powershell
$settings = Join-Path $env:LOCALAPPDATA 'UNIARC\split.env'
docker --context desktop-linux compose -p uniarc-local --env-file $settings -f compose.local.yaml up -d --build
docker --context desktop-linux compose -p uniarc-local --env-file $settings -f compose.local.yaml ps
```

The normal stack uses the repository Dockerfile, can contact external news
sources and starts real scheduled jobs. Provide any approved provider settings
separately before using live integrations. The staging test below is isolated.
The earlier single-process command python main.py remains available for
backward compatibility. Never run it alongside the split stack on the same
database. Its startup includes its own scheduler.

## Operation

* The web lifespan initializes the schema and Firebase and skips all scheduled
  work when UNIARC_ROLE is web. The scheduler runs python main.py scheduler.
  Only that process runs setup tasks and starts the job loop in split mode.
* Use a direct PostgreSQL connection for the session-level scheduler lock.
  Do not use transaction pooling for it. A second standalone process exits
  if it cannot acquire that lock. The cycle lock separately prevents overlap.
* Each split process allows up to 20 SQLAlchemy connections. Plan for 80
  plus the dedicated scheduler connection and administrative headroom.
* Web liveness is at /health. Check /api/v2/system/health for the last
  actual cycle result. Scheduler health checks a local heartbeat every
  15 seconds. It is not proof of a successful publication.
* A scheduler restart schedules a startup run after 10 seconds. The regular
  interval is 15 minutes. Existing daily jobs remain in the scheduler.
  Stop the stack with the same Compose options and stop. Do not delete
  the data volume when retaining local news or account state.

## Isolated repeat test

Use an unused project name, new volumes, no production secrets and the
private test network. The test override has no host ports. It replaces the
Firebase token verifier with a local signed-session fixture and substitutes
offline feeds and model output. The web lifespan, database, APScheduler,
RSS collector, lightweight verifier, digest publisher and account APIs run
normally. The production Dockerfile does not copy the test adapters.
Do not deploy the test image.

Use a separate private test env file with independent random hex values for
UNIARC_DB_PASSWORD, UNIARC_ADMIN_SECRET and TEST_SECRET. The following
commands assume a local reader runtime named u49runtime, or supply the
normal built application image as the RUNTIME build argument.

```powershell
docker --context desktop-linux build --build-arg RUNTIME=u49runtime -t uniarc-local:split-test -f staging/reader_load/Dockerfile.split .
$project = 'uniarc-check-' + [guid]::NewGuid().ToString('N').Substring(0,8)
$opts = @('--context','desktop-linux','compose','-p',$project,'--env-file',$testEnv,'-f','compose.local.yaml','-f','staging/reader_load/compose.test.yaml')
docker @opts up -d --no-build --pull never --wait postgres redis
docker @opts run --rm --no-deps web python stage_seed.py
docker @opts up -d --no-build --pull never --wait web
docker @opts run -d --no-deps --name "$project-driver" driver
docker @opts up -d --no-build --pull never scheduler
docker --context desktop-linux logs -f "$project-driver"
docker --context desktop-linux wait "$project-driver"
docker @opts logs scheduler
```

Set $testEnv to the absolute test env file path before running the commands.
Check each command before continuing. The test requires a fresh seed.
The driver waits for automatic publication, runs for 900 seconds, then
checks that every phone simulation sees a new cycle and new Home article
IDs. It fails if Saved operations take 10 seconds or longer. An exit code
of 0, two completed scheduler cycles and healthy services are required.
Only after verifying the project name and confirming the volumes contain
only synthetic data, remove the test driver and the disposable project.

```powershell
docker --context desktop-linux rm "$project-driver"
docker @opts down --volumes
```
