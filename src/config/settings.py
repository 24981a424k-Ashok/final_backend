import os
from pathlib import Path
from dotenv import load_dotenv

# Suppress TensorFlow oneDNN info logs
os.environ['TF_ENABLE_ONEDNN_OPTS'] = '0'
os.environ['TF_CPP_MIN_LOG_LEVEL'] = '2'

load_dotenv()

# Project Root
BASE_DIR = Path(__file__).resolve().parent.parent.parent
# Data Directory - Priority: /app/data (HF), then project-local 'data'
DATA_DIR_ENV = os.getenv("DATA_DIR_PATH")
if DATA_DIR_ENV:
    DATA_DIR = Path(DATA_DIR_ENV)
elif Path("/app/data").exists():
    DATA_DIR = Path("/app/data")
else:
    DATA_DIR = BASE_DIR / "data"

DATA_DIR.mkdir(exist_ok=True, parents=True)

# 0. Base News Retrieval Keys
NEWS_API_KEYS = list(filter(None, [
    os.getenv("NEWS_API_KEY"),
    *[os.getenv(f"NEWS_API_KEY_{i}") for i in range(1, 11)]
]))
# Deduplicate
NEWS_API_KEYS = list(dict.fromkeys(NEWS_API_KEYS))
if os.getenv("NEWS_API_ENABLED", "").strip().lower() not in ("1", "true", "on"):
    NEWS_API_KEYS = []
NEWS_API_KEY = NEWS_API_KEYS[0] if NEWS_API_KEYS else None

GNEWS_API_KEY = os.getenv("GNEWS_API_KEY")
GNEWS_API_KEY_2 = os.getenv("GNEWS_API_KEY_2")
if os.getenv("GNEWS_ENABLED", "").strip().lower() not in ("1", "true", "on"):
    GNEWS_API_KEY = GNEWS_API_KEY_2 = None

# 1. OpenAI Pool (Up to 20 Keys for High-Performance Translation & Analysis)
OPENAI_API_KEYS = list(filter(None, [
    os.getenv("OPENAI_API_KEY"),
    *[os.getenv(f"OPENAI_KEY_{i}") for i in range(1, 21)]
]))
# Deduplicate
OPENAI_API_KEYS = list(dict.fromkeys(OPENAI_API_KEYS))
OPENAI_API_KEY = OPENAI_API_KEYS[0] if OPENAI_API_KEYS else None

# 2. Groq Pool (Up to 15 Keys for High-Performance Fallback)
GROQ_API_KEYS = list(filter(None, [
    os.getenv("GROQ_API_KEY"),
    *[os.getenv(f"GROQ_KEY_{i}") for i in range(1, 16)]
]))
# Deduplicate
GROQ_API_KEYS = list(dict.fromkeys(GROQ_API_KEYS))
GROQ_API_KEY = GROQ_API_KEYS[0] if GROQ_API_KEYS else None
GROQ_CHAT_MODEL = os.getenv("GROQ_CHAT_MODEL") or "openai/gpt-oss-120b"
GROQ_TRANSLATION_MODEL = os.getenv("GROQ_TRANSLATION_MODEL") or GROQ_CHAT_MODEL

# Explicit Premium Exports for Targeting
OPENAI_KEY_1 = os.getenv("OPENAI_KEY_1")
OPENAI_KEY_2 = os.getenv("OPENAI_KEY_2")
OPENAI_KEY_3 = os.getenv("OPENAI_KEY_3")
GROQ_KEY_1 = os.getenv("GROQ_KEY_1")
GROQ_KEY_2 = os.getenv("GROQ_KEY_2")
HUGGINGFACE_API_KEY = os.getenv("HUGGINGFACE_API_KEY")
CRICKET_API_KEY = os.getenv("CRICKET_API_KEY")
# GOOGLE_TRANSLATE_API_KEY = os.getenv("GOOGLE_TRANSLATE_API_KEY")
NVIDIA_API_KEYS = list(filter(None, [
    os.getenv("NVIDIA_KEY_1"),
    os.getenv("NVIDIA_KEY_2"),
    os.getenv("NVIDIA_API_KEY")
]))
NVIDIA_API_KEYS = list(dict.fromkeys(NVIDIA_API_KEYS))
NVIDIA_API_KEY = NVIDIA_API_KEYS[0] if NVIDIA_API_KEYS else None

# Microsoft Translator API Configuration
MICROSOFT_TRANSLATOR_KEY = os.getenv("MICROSOFT_TRANSLATOR_KEY")
MICROSOFT_TRANSLATOR_REGION = os.getenv("MICROSOFT_TRANSLATOR_REGION", "eastasia")
MICROSOFT_TRANSLATOR_ENDPOINT = os.getenv("MICROSOFT_TRANSLATOR_ENDPOINT", "https://api.cognitive.microsofttranslator.com/")

# DeepL API Configuration
DEEPL_API_KEY = os.getenv("DEEPL_API_KEY")

# Specialized Fallbacks (Maintained for legacy compatibility but effectively mapped to pools)
GROQ_KEY_TELUGU = GROQ_API_KEY
GROQ_KEY_HINDI = GROQ_API_KEY
GROQ_KEY_MALAYALAM = GROQ_API_KEY
GROQ_KEY_TAMIL = GROQ_API_KEY
GROQ_KEY_CRYSTAL_BALL = GROQ_API_KEY

# Translation Keys mapped to OpenAI pool
TRANSLATION_KEYS = list(dict.fromkeys(filter(None, [
    *OPENAI_API_KEYS, *[os.getenv(f"TRANSLATION_OPENAI_KEY_{i}") for i in range(1, 21)]
])))


# Firebase Config
FIREBASE_API_KEY = os.getenv("FIREBASE_API_KEY")
FIREBASE_AUTH_DOMAIN = os.getenv("FIREBASE_AUTH_DOMAIN")
FIREBASE_PROJECT_ID = os.getenv("FIREBASE_PROJECT_ID")
FIREBASE_STORAGE_BUCKET = os.getenv("FIREBASE_STORAGE_BUCKET")
FIREBASE_MESSAGING_SENDER_ID = os.getenv("FIREBASE_MESSAGING_SENDER_ID")
FIREBASE_APP_ID = os.getenv("FIREBASE_APP_ID")

# Database Configuration
_env_db_url = os.getenv("DATABASE_URL", "")
if _env_db_url == "sqlite:///:memory:":
    DATABASE_URL = _env_db_url
elif _env_db_url.startswith("sqlite:///"):
    _db_path_part = _env_db_url.replace("sqlite:///", "")
    if not os.path.isabs(_db_path_part):
        # Strip common prefixes that might cause double-joining
        for prefix in ["app/data/", "data/"]:
            if _db_path_part.startswith(prefix):
                _db_path_part = _db_path_part.replace(prefix, "", 1)
                break
        _abs_db_path = (DATA_DIR / _db_path_part).resolve().absolute()
        DATABASE_URL = f"sqlite:///{_abs_db_path.as_posix()}"
    else:
        DATABASE_URL = _env_db_url
elif _env_db_url.startswith("postgresql://") or _env_db_url.startswith("postgresql+psycopg2://"):
    # SQLAlchemy requires postgresql+psycopg2:// to connect using psycopg2
    if _env_db_url.startswith("postgresql://"):
        DATABASE_URL = _env_db_url.replace("postgresql://", "postgresql+psycopg2://", 1)
    else:
        DATABASE_URL = _env_db_url
else:
    # Use default
    _default_db = (DATA_DIR / "news.db").resolve().absolute()
    DATABASE_URL = _env_db_url or f"sqlite:///{_default_db.as_posix()}"

# Log the configured database driver without connection details.
print(f"[BOOT] DATABASE DRIVER: {DATABASE_URL.partition(':')[0]}")

VECTOR_DB_PATH = DATA_DIR / "vector_store.index"

# News Setting
NEWS_SOURCES_RSS = [
    "http://feeds.bbci.co.uk/news/world/rss.xml",
    "https://feeds.reuters.com/reuters/businessNews",
    "https://techcrunch.com/feed/",
    "https://www.theverge.com/rss/index.xml",
    "https://timesofindia.indiatimes.com/rssfeedstopstories.cms"
]

# Web Setting
PORT = int(os.getenv("PORT", 7860))
VAPID_PUBLIC_KEY = os.getenv("VAPID_PUBLIC_KEY")
VAPID_PRIVATE_KEY = os.getenv("VAPID_PRIVATE_KEY")
SCHEDULE_TIME = os.getenv("SCHEDULE_TIME", "06:00")
MIN_CREDIBILITY_SCORE = 0.4  # Lowered from 0.6 for better density
SIMILARITY_THRESHOLD = 0.85

# NewsData.io Settings
NEWSDATA_STUDENT_API_KEY = os.getenv("NEWSDATA_STUDENT_API_KEY")

# Admin Credentials — MUST be set via environment variables (no insecure defaults)
ADMIN_EMAIL = os.getenv("ADMIN_EMAIL")
ADMIN_PASSWORD = os.getenv("ADMIN_PASSWORD")
ADMIN_JWT_SECRET = os.getenv("ADMIN_JWT_SECRET") or os.getenv("ADMIN_SECRET_TOKEN")
OTP_HASH_SECRET = os.getenv("OTP_HASH_SECRET") or os.getenv("TWILIO_AUTH_TOKEN") or ADMIN_JWT_SECRET

# Redis Configuration
REDIS_URL = os.getenv("REDIS_URL", "")

# Resend Email Configuration
RESEND_API_KEY = os.getenv("RESEND_API_KEY")
RESEND_SENDER = os.getenv("RESEND_SENDER", "UniArc Intelligence <onboarding@resend.dev>")
DEVELOPER_ALERT_EMAIL = os.getenv("DEVELOPER_ALERT_EMAIL", "teamuniarc@yahoo.com")

# Sentry Configuration
SENTRY_DSN = os.getenv("SENTRY_DSN", "")
