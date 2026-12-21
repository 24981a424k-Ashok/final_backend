# UniArc backend

For three API workers and one scheduler, use the [local split setup](LOCAL_SPLIT.md).
Keep that setup separate from the single-process command below.

Use Python 3.12. The full install includes CPU PyTorch for embedding-based
deduplication. For lightweight RSS verification, install only
`requirements-runtime.txt` and set `DISABLE_SBERT=true`. Both profiles include
Lingua. The Firebase Functions project uses its own requirements file.

```powershell
python -m pip install -r requirements.txt
python -m src.utils.migrations
python main.py
```

Copy .env.example to .env and supply the credentials for the services you use.
Firebase accepts either FIREBASE_SERVICE_ACCOUNT_PATH or inline FIREBASE_SERVICE_ACCOUNT_JSON.
The separate UniArc app uses EXPO_PUBLIC_API_BASE_URL to select this API. The
backend hosts the admin dashboard at /api/admin/dashboard. Set
ADMIN_ACCOUNTS_JSON in your secret store to configure individual admin accounts.
Existing ADMIN_EMAIL and ADMIN_PASSWORD settings remain supported.

DATABASE_URL selects PostgreSQL or SQLite. Without it, SQLite uses news.db in
DATA_DIR_PATH. Back up an existing database before applying schema upgrades.
Startup runs the same idempotent migration command. Some legacy phone records
have no trustworthy ownership evidence and require account support to reconnect.

GET /health reports web liveness. GET /api/v2/system/health reports the
latest cycle attempt, success and collection status. Configure PRETRANSLATE_LANGUAGES
to choose which languages the warmup prepares first.
