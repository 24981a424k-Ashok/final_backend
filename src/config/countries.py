"""Shared country codes, names and publisher assignments."""
COUNTRY_REGISTRY = {
    "jp": ("Japan", "japanese", "japan jp"),
    "us": ("USA", "english", "usa us america"),
    "in": ("India", "hindi", "india in bharat"),
    "gb": ("UK", "english", "uk gb britain england"),
    "ru": ("Russia", "russian", "russia ru"),
    "de": ("Germany", "german", "germany de"),
    "fr": ("France", "french", "france fr"),
    "sg": ("Singapore", "english", "singapore sg"),
    "cn": ("China", "chinese", "china cn zh"),
    "ae": ("UAE", "arabic", "uae ae dubai"),
    "au": ("Australia", "english", "australia au"),
    "ca": ("Canada", "english", "canada ca"),
    "es": ("Spain", "spanish", "es"),
    "it": ("Italy", "italian", "it"),
    "br": ("Brazil", "portuguese", "br"),
    "mx": ("Mexico", "spanish", "mx"),
    "ar": ("Argentina", "spanish", "ar"),
    "cl": ("Chile", "spanish", "cl"),
    "co": ("Colombia", "spanish", "co"),
    "pe": ("Peru", "spanish", "pe"),
    "pt": ("Portugal", "portuguese", "pt"),
    "nl": ("Netherlands", "dutch", "nl"),
    "be": ("Belgium", "dutch", "be"),
    "ch": ("Switzerland", "german", "ch"),
    "at": ("Austria", "german", "at"),
    "pl": ("Poland", "polish", "pl"),
    "se": ("Sweden", "swedish", "se"),
    "fi": ("Finland", "finnish", "fi"),
    "ie": ("Ireland", "english", "ie"),
    "gr": ("Greece", "greek", "gr"),
    "cz": ("Czechia", "czech", "cz"),
    "hu": ("Hungary", "hungarian", "hu"),
    "ro": ("Romania", "romanian", "ro"),
    "ua": ("Ukraine", "ukrainian", "ua"),
    "tr": ("Turkey", "turkish", "tr"),
    "il": ("Israel", "hebrew", "il"),
    "eg": ("Egypt", "arabic", "eg"),
    "sa": ("Saudi Arabia", "arabic", "sa"),
    "qa": ("Qatar", "arabic", "qa"),
    "za": ("South Africa", "english", "za"),
    "ng": ("Nigeria", "english", "ng"),
    "ke": ("Kenya", "english", "ke"),
    "gh": ("Ghana", "english", "gh"),
    "nz": ("New Zealand", "english", "nz"),
    "kr": ("South Korea", "korean", "kr"),
    "tw": ("Taiwan", "chinese", "tw"),
    "hk": ("Hong Kong", "chinese", "hk"),
    "pk": ("Pakistan", "urdu", "pk"),
    "bd": ("Bangladesh", "bengali", "bd"),
    "id": ("Indonesia", "indonesian", "id"),
    "my": ("Malaysia", "malay", "my"),
    "ph": ("Philippines", "english", "ph"),
    "vn": ("Vietnam", "vietnamese", "vn"),
    "th": ("Thailand", "thai", "th"),
    "ma": ("Morocco", "arabic", "ma"),
}
_ADDITIONAL_ALIASES = {
    "us": {"united states", "united states of america"},
    "gb": {"united kingdom", "great britain"},
    "ae": {"united arab emirates", "abu dhabi"},
}
GNEWS_COUNTRIES = tuple(code for code in COUNTRY_REGISTRY if code != "ae")
RSS_SOURCE_COUNTRIES = {
    "nhk-japan": "jp", "guardian-uk": "gb", "bbc-news": "gb", "bbc-world": "gb",
    "bbc-sports": "gb", "tagesschau-de": "de", "lemonde-fr": "fr", "kommersant-ru": "ru",
    "straitstimes-singapore": "sg", "nyt-us": "us", "cnn-us": "us", "cnn-politics": "us",
    "cnn-international": "us", "times-of-india": "in", "ndtv-top": "in", "news18-india": "in",
    "zaobao-china": "cn",
}


def normalize_country(value):
    key = (value or "").strip().lower()
    if key in ("", "global", "all"):
        return "Global", ["global", "all"], "english", None
    for code, (name, language, aliases) in COUNTRY_REGISTRY.items():
        keys = {name.lower(), code} | set(aliases.split()) | _ADDITIONAL_ALIASES.get(code, set())
        if key in keys:
            return name, sorted(keys), language, code
    return str(value).strip().capitalize(), [key], "english", "global"


def country_coverage(stories):
    """Count only distinct, supported editions with usable articles."""
    codes = set()
    seen = set()
    for row in stories:
        title = (row.get("title") or "").strip().casefold()
        key = row.get("url") or row.get("id") or title
        code = normalize_country(row.get("country") or row.get("country_code"))[3]
        if title and key not in seen and title not in seen and code in COUNTRY_REGISTRY:
            codes.add(code)
            seen.update((key, title))
    return dict(countries=len(codes), target=41, target_met=len(codes)>=41,
                missing=sorted(set(COUNTRY_REGISTRY)-codes))


def english_home_candidate(row):
    title = row.get("title") or ""
    return ((row.get("lang") or "english").lower() in ("english", "en")
            and bool(title) and sum(c.isascii() for c in title) > len(title) * .80)


def english_home_rows(digest):
    """Fill missing editions with eligible stories already ranked in this digest."""
    rows = [row for row in digest.get("top_stories", []) if english_home_candidate(row)]
    missing = set(country_coverage(rows)["missing"])
    seen = {row.get("id") for row in rows}
    for name, stories in (digest.get("countries") or {}).items():
        code = normalize_country(name)[3]
        if code not in missing:
            continue
        for row in stories:
            if (row.get("id") not in seen and row.get("category") != "AI Tech"
                    and english_home_candidate(row)):
                rows.append(dict(row))
                seen.add(row.get("id"))
                missing.remove(code)
                break
    return rows[:50]
