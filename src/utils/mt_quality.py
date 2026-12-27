"""Conservative checks on model hypotheses. No alternative is safer than a known contradiction."""
import re
import unicodedata

_DAYS = {
    "en": "monday tuesday wednesday thursday friday saturday sunday",
    "es": "lunes martes miércoles jueves viernes sábado domingo",
    "it": "lunedì martedì mercoledì giovedì venerdì sabato domenica",
    "nl": "maandag dinsdag woensdag donderdag vrijdag zaterdag zondag",
    "fr": "lundi mardi mercredi jeudi vendredi samedi dimanche",
    "de": "montag dienstag mittwoch donnerstag freitag samstag sonntag",
}
# Rain, high intensity, low intensity, explicit negation.
_TERMS = {
    "es": (r"lluvias?|aguaceros?|precipitaciones?", r"fuertes?|intens[ao]s?|torrencial(?:es)?|abundantes?",
           r"liger[ao]s?|leves?|débil(?:es)?", r"no|nunca|jamás"),
    "it": (r"pioggia|piogge|precipitazioni", r"fort[ei]|intens[ae]|abbondant[ei]|torrenzial[ei]",
           r"legger[ae]|debol[ei]|liev[ei]", r"non|mai"),
    "nl": (r"regen|regenval|regenbuien", r"zware|zwaar|hevige?|flinke?|intens[e]?",
           r"lichte?|zwakke?", r"niet|nooit|geen"),
    "fr": (r"pluies?|précipitations?", r"fortes?|abondantes?|intenses?|torrentielles?",
           r"légères?|faibles?", r"pas|jamais|aucune?"),
    "de": (r"regen|starkregen|regenfälle|niederschläge", r"stark\w*|heftig\w*|intensiv\w*",
           r"leicht\w*|schwach\w*", r"nicht|nie|kein\w*"),
}


def _numbers(value):
    normalized = "".join(str(unicodedata.decimal(c)) if c.isdecimal() else c for c in value)
    return sorted(re.findall(r"\d+", normalized))


def _days(text, lang):
    words = re.findall(r"[^\W\d_]+", text.casefold())
    return sorted(i for i, name in enumerate(_DAYS[lang].split()) for word in words if word == name)


def select(source, lang, candidates):
    """Honor beam order among candidates that retain checked facts."""
    source = unicodedata.normalize("NFC", source)
    candidates = [unicodedata.normalize("NFC", c).strip() for c in candidates]
    if not source.lstrip().startswith(">"):
        candidates = [c.removeprefix("> ").strip() for c in candidates]
    if lang == "ms" and re.search(r"\bgovernment\b", source, re.I):
        # Prefer the Malay term when a beam also offers the Indonesian form.
        candidates.sort(key=lambda c: not re.search(r"\bkerajaan\b", c, re.I))
    names = set()
    if lang in _TERMS:
        # If the model can copy an internal proper name, prefer hypotheses
        # that keep it. Do not require Latin names in non-Latin scripts.
        names = {w for w in re.findall(r"\b[A-Z][a-z]{2,}\b", source)
                 if any(re.search(rf"\b{w}\b", c) for c in candidates)}
    for text in candidates:
        if not text or text == source or _numbers(text) != _numbers(source):
            continue
        if lang in _TERMS:
            if _days(source, "en") != _days(text, lang):
                continue
            if any(not re.search(rf"\b{name}\b", text) for name in names):
                continue
            rain, high, low, negative = (bool(re.search(rf"\b(?:{p})\b", text, re.I))
                                         for p in _TERMS[lang])
            if re.search(r"\b(not|never)\b|n['’]t\b", source, re.I) and not negative:
                continue
            intensity = re.search(r"\b(heavy|torrential|intense|light)\s+rain(?:fall|s)?\b", source, re.I)
            if intensity:
                light = intensity[1].lower() == "light"
                if not rain or high == low or low != light:
                    continue
        return text
    return None


def alternate(text, lang):
    """Offer a second English wording only for a known ambiguous phrase."""
    if lang in {"el", "ko"}:
        return re.sub(r"\bheavy rain(?:fall)?\b",
                      lambda m: "Intense rainfall" if m[0][0].isupper() else "intense rainfall",
                      text, flags=re.I)
    if lang == "sv":
        return re.sub(r"\b(heavy) rain(?:fall)? is\b", r"\1 rains are", text, flags=re.I)
    if lang not in {"fr", "de", "it", "nl"}:
        return re.sub(r"\b(heavy|light|intense|torrential) rain\b", r"\1 rainfall", text, flags=re.I)
    return text


# Use the same local model in the reverse direction on fact-sensitive
# sentences. These checks screen contradictions, not translation fluency.
_FACTS = {
    "negative": r"\b(?:never|not|no)\b|n['’]t\b",
    "up": r"\b(?:rose|risen|increased|grew|climbed|surged|gained)\b",
    "down": r"\b(?:fell|fallen|decreased|declined|dropped|plunged|shrank)\b",
    "rain": r"\b(?:rain(?:fall|s|y|ing|ed)?|downpours?)\b",
    "snow": r"\bsnow(?:fall|storms?|s|ing|ed)?\b",
    "severe": r"\b(?:heavy|heavily|torrential|intense|intensely|strong|strongly|severe|severely|abundant)\b",
    "light": r"\b(?:light|lightly|slight|slightly|weak|mild|little|scant)\b",
}
_MONTHS = "january february march april may june july august september october november december".split()


def signature(text):
    facts = {name for name, pattern in _FACTS.items() if re.search(pattern, text, re.I)}
    if not facts.intersection({"rain", "snow"}):
        facts.difference_update({"severe", "light"})
    months = [w.lower() for w in re.findall(r"\b[A-Z][a-z]+\b", text) if w.lower() in _MONTHS and (w != "May" or not text.startswith("May "))]
    return facts, _days(text, "en"), sorted(months)


def verify_reverse(source, back):
    if signature(source) != signature(back) or _numbers(source) != _numbers(back):
        return False
    # Check internal capitalized names, without requiring their Latin spelling
    # in the target language. Conservative on place names with local aliases.
    names = re.findall(r"\b[A-Z][a-z]{2,}\b", source[1:])
    return all(re.search(rf"\b{w}\b", back, re.I) for w in names)


def checked_choice(text, lang, candidates, reverse):
    preferred = select(text, lang, candidates)
    if not preferred or not any(signature(text)):
        return preferred
    # Direct lexicon checks cover these weather reports. Only the other
    # languages need an additional model pass for a simple forecast.
    facts, _, months = signature(text)
    if (lang in _TERMS and not months and facts in ({"rain", "severe"}, {"rain", "light"})
            and re.search(r"\b(heavy|torrential|intense|light)\s+rain(?:fall|s)?\b", text, re.I)):
        return preferred
    # Include candidates from both phrasings without accepting an unchecked beam.
    choices = [preferred]
    for other in (candidates[4:]+candidates[:4]):
        if other in choices:
            continue
        candidate = select(text, lang, [other])
        if candidate:
            choices.append(candidate)
        if len(choices) == 3:
            break
    for candidate, back in zip(choices, reverse(choices), strict=True):
        if verify_reverse(text, back):
            return candidate
    return None
