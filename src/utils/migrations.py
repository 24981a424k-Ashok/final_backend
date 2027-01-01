"""Versioned schema upgrades for the configured PostgreSQL or SQLite database."""
from sqlalchemy import Column, MetaData, String, Table, inspect, select, text

_versions = Table("schema_versions", MetaData(), Column("revision", String(32), primary_key=True))


def _columns(connection, table, definitions):
    existing = {column["name"] for column in inspect(connection).get_columns(table)}
    for name, declaration in definitions.items():
        if name not in existing:
            connection.execute(text(f"ALTER TABLE {table} ADD COLUMN {name} {declaration}"))


def _upgrade_legacy(connection):
    _columns(connection, "users", {
        "push_token": "VARCHAR", "preferred_language": "VARCHAR DEFAULT 'english'",
        "bio": "TEXT", "profile_image_url": "TEXT", "bounty_points": "INTEGER DEFAULT 0",
        "current_streak": "INTEGER DEFAULT 0", "streak_history": "JSON DEFAULT '{}'",
        "subscription_status": "VARCHAR DEFAULT 'free'", "last_active_date": "TIMESTAMP",
        "created_at": "TIMESTAMP",
    })
    _columns(connection, "raw_news", {"country": "VARCHAR"})
    _columns(connection, "verified_news", {
        "country": "VARCHAR", "lang": "VARCHAR DEFAULT 'english'", "sub_category": "VARCHAR",
        "translation_cache": "JSON DEFAULT '{}'", "audio_url": "VARCHAR",
    })


def _upgrade_reader_state(connection):
    _columns(connection, "users", {"verified_login_phone": "VARCHAR", "notification_preferences": "JSON"})
    _columns(connection, "verified_news", {"archived_at": "TIMESTAMP"})
    # A legacy token with multiple owners cannot be assigned safely. Re-register it on app launch.
    connection.execute(text("""UPDATE users SET push_token = NULL WHERE push_token IN (
        SELECT push_token FROM users WHERE push_token IS NOT NULL GROUP BY push_token HAVING COUNT(*) > 1
    )"""))
    connection.execute(text("CREATE UNIQUE INDEX IF NOT EXISTS uq_users_push_token ON users (push_token)"))
    connection.execute(text("CREATE UNIQUE INDEX IF NOT EXISTS uq_users_verified_login_phone ON users (verified_login_phone)"))
    # Preserve sign-in for a unique Twilio account created within a current-generation verified OTP.
    connection.execute(text("""UPDATE users SET verified_login_phone = phone
        WHERE verified_login_phone IS NULL AND phone IS NOT NULL AND firebase_uid LIKE 'twilio_%'
        AND phone IN (SELECT phone FROM users GROUP BY phone HAVING COUNT(*) = 1)
        AND EXISTS (SELECT 1 FROM otp_verifications AS otp WHERE otp.phone = users.phone
            AND otp.is_verified IS TRUE AND otp.otp_code LIKE 'v2:%'
            AND users.created_at >= otp.created_at AND users.created_at <= otp.expires_at)
    """))


def _reader_indexes(connection):
    connection.execute(text("CREATE INDEX IF NOT EXISTS ix_saved_user_story ON saved_articles (user_id, news_id)"))
    connection.execute(text("CREATE INDEX IF NOT EXISTS ix_history_user_date ON read_history (user_id, read_at)"))
    connection.execute(text("CREATE INDEX IF NOT EXISTS ix_history_user_story_date ON read_history (user_id, news_id, read_at)"))


def _student_index(connection):
    if connection.dialect.name != "postgresql":
        return
    from sqlalchemy import column
    from types import SimpleNamespace
    from src.utils.student_candidates import student_candidates

    # Compile only the constant, unqualified predicate (no request data).
    cols = SimpleNamespace(**{name: column(name) for name in ("category", "sub_category", "title")})
    predicate = student_candidates(cols, postgres=True).compile(
        dialect=connection.dialect, compile_kwargs={"literal_binds": True})
    connection.exec_driver_sql(
        "CREATE INDEX IF NOT EXISTS ix_student_recent_v3 ON verified_news "
        "(created_at DESC, impact_score DESC) WHERE archived_at IS NULL "
        "AND is_fake IS NOT TRUE AND (" + str(predicate) + ")")


def run_migrations(engine, metadata):
    with engine.begin() as connection:
        if connection.dialect.name == "postgresql":
            connection.execute(text("SELECT pg_advisory_xact_lock(7180512034)"))
        elif connection.dialect.name == "sqlite":
            connection.exec_driver_sql("BEGIN IMMEDIATE")

        metadata.create_all(connection)
        _versions.create(connection, checkfirst=True)
        applied = set(connection.execute(select(_versions.c.revision)).scalars())
        for revision, upgrade in (("0001_legacy_columns", _upgrade_legacy),
                                  ("0002_reader_state", _upgrade_reader_state),
                                  ("0003_reader_indexes", _reader_indexes),
                                  ("0004_student_recent_v3", _student_index)):
            if revision not in applied:
                upgrade(connection)
                connection.execute(_versions.insert().values(revision=revision))


if __name__ == "__main__":
    from src.database.models import init_db
    init_db()
    print("Database schema is current.")
