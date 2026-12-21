from src.database.models import SystemConfig

_PHONE_PREFIX = "notification_phone:"


def notification_phone(db, user):
    verified = user.verified_login_phone
    preferences = user.notification_preferences or {}
    if not verified or not preferences.get("smsEnabled") or not preferences.get("globalEnabled", True):
        return None
    phone = db.query(SystemConfig.config_value).filter_by(config_key=f"{_PHONE_PREFIX}{user.id}").scalar()
    return verified if phone is None else phone if phone == verified else None


def notification_phone_overrides(db):
    return {int(key[len(_PHONE_PREFIX):]): phone for key, phone in db.query(
        SystemConfig.config_key, SystemConfig.config_value
    ).filter(SystemConfig.config_key.startswith(_PHONE_PREFIX, autoescape=True))
        if key[len(_PHONE_PREFIX):].isdigit()}


def save_notification_phone(db, user, phone):
    key = f"{_PHONE_PREFIX}{user.id}"
    entry = db.query(SystemConfig).filter_by(config_key=key).first()
    if entry is None:
        entry = SystemConfig(config_key=key)
        db.add(entry)
    entry.config_value = phone
