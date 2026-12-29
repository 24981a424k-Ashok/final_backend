import logging
from functools import lru_cache
import random
import json
import asyncio
import time
import httpx
import re
import html
import hashlib
from pathlib import Path
from tempfile import NamedTemporaryFile
from threading import Lock
from sqlalchemy import Text, cast
from typing import List, Dict, Any, Union
from openai import AsyncOpenAI
from lingua import Language, LanguageDetectorBuilder
from src.config import settings
from src.utils import local_mt
from src.database.models import SessionLocal, VerifiedNews

logger = logging.getLogger(__name__)
_EXTERNAL_CACHE_LOCK = Lock()
LANGUAGE_CODES = dict(zip(
    "en hi te ta ml kn mr bn gu es fr de ar zh ja ko pa pt tr ru it vi id or as nl sv th pl ur uk fa el ro tl ms he fi hu cs".split(),
    "english hindi telugu tamil malayalam kannada marathi bengali gujarati spanish french german arabic chinese japanese korean punjabi portuguese turkish russian italian vietnamese indonesian odia assamese dutch swedish thai polish urdu ukrainian persian greek romanian tagalog malay hebrew finnish hungarian czech".split(),
))
_DETECTION_LANGUAGES = {
    member: code.lower() for member in Language.all()
    if (code := member.iso_code_639_1.name).lower() in LANGUAGE_CODES
}
_SHARED_SCRIPTS = {"hindi", "marathi", "arabic", "persian", "urdu", "russian", "ukrainian", "chinese", "japanese", "bengali", "assamese"}
_LANGUAGE_ALIASES = {"ka": "kn", "zh-cn": "zh", "zh-tw": "zh", "fil": "tl", "oriya": "or"}
_STORY_FIELDS = {
    "t": ("title", "headline", "news_headline"),
    "b": ("bullets", "summary_bullets", "intelligence_summary"),
    "w": ("why", "why_it_matters"),
    "m": ("summary",),
    "a": ("affected", "who_is_affected"),
    "c": ("content", "description"),
    "s": ("short_impact", "short_term", "short_term_impact"),
    "l": ("long_impact", "long_term", "long_term_impact"),
}


def normalize_language(value: str | None) -> str:
    lang = (value or "english").strip().lower().replace("_", "-") or "english"
    lang = _LANGUAGE_ALIASES.get(lang, lang)
    return LANGUAGE_CODES.get(lang, lang)


@lru_cache(maxsize=1)
def _language_detector():
    return LanguageDetectorBuilder.from_languages(*_DETECTION_LANGUAGES).build()


@lru_cache(maxsize=8192)
def _detect_language(text):
    bengali_letters = re.findall(r"[\u0980-\u09FF]", text)
    if len(bengali_letters) >= 3 and re.search(r"[ৰৱ]", text):
        return "assamese"
    # Hindi and Marathi share Devanagari. Short Hindi headlines can be
    # misclassified even with several unambiguous Hindi function words.
    if re.search(r"[\u0900-\u097f]", text):
        words = set(re.findall(r"[\u0900-\u0963]+", text))
        hindi = words.intersection("की का के में है हैं से को बाद लिए पर और".split())
        marathi = words.intersection("आहे आहेत आणि मध्ये या करण्यात".split())
        if len(hindi) >= 2 and not marathi:
            return "hindi"
    words = set(re.findall(r"[a-z]+", text.casefold()))
    if words & {"biaya", "kualitas", "kantor", "universitas", "jadwal", "berita"} and words & {"dan", "dapat", "untuk", "yang", "pada"}:
        return "indonesian"
    match = _language_detector().detect_language_of(text)
    return LANGUAGE_CODES.get(_DETECTION_LANGUAGES.get(match))


def _story_text(story):
    fields = {}
    for key, aliases in _STORY_FIELDS.items():
        value = next((story[name] for name in aliases if story.get(name)), None)
        if key == "b":
            values = [value] if isinstance(value, str) else value
            if isinstance(values, list):
                bullets = [text.strip() for text in values if isinstance(text, str) and text.strip()]
                if bullets:
                    fields[key] = bullets
        elif isinstance(value, str) and value.strip():
            fields[key] = value.strip()
    if fields.get("m") == fields.get("w"):
        fields.pop("m", None)
    return fields


GROQ_BASE_URL = "https://api.groq.com/openai/v1"
GROQ_MODEL = settings.GROQ_TRANSLATION_MODEL
HF_NLLB_URL = "https://api-inference.huggingface.co/models/facebook/nllb-200-distilled-600M"

def _number_facts(text):
    import unicodedata
    text = "".join(str(unicodedata.decimal(c)) if c.isdecimal() else c for c in text)
    text = text.replace("\u2212", "-").replace("\u066a", "%").replace("\u066b", ".")
    return sorted(re.findall(r"(?<!\d)[+-]?\d+(?:[.,]\d+)*(?:\s*%)?", re.sub(r"\s+%", "%", text)))


class NewsTranslator:
    def __init__(self):
        # 1. Gather unique non-empty keys from settings pools
        self.openai_keys = [] if local_mt.local_only() else list(dict.fromkeys([k for k in settings.TRANSLATION_KEYS if k]))
        self.groq_keys = [] if local_mt.local_only() else list(dict.fromkeys([k for k in settings.GROQ_API_KEYS if k]))
        
        # Combined Pool for high-speed rotation
        self.all_keys = self.openai_keys + self.groq_keys
        self.current_key_idx = 0
        
        # 2. Key Status Tracking (To prevent spamming dead/limited keys)
        self._key_status = {}
        
        
        # NLLB Language Mapping
        self.nllb_map = {
            "English": "eng_Latn", "Telugu": "tel_Telu", "Hindi": "hin_Deva", "Tamil": "tam_Taml",
            "Kannada": "kan_Knda", "Malayalam": "mal_Mlym", "Marathi": "mar_Deva",
            "Bengali": "ben_Beng", "Gujarati": "guj_Gujr", "Arabic": "arb_Arab",
            "Japanese": "jpn_Jpan", "Spanish": "spa_Latn", "French": "fra_Latn",
            "German": "deu_Latn", "Russian": "rus_Cyrl", "Chinese": "zho_Hans",
            "Korean": "kor_Hang", "Portuguese": "por_Latn", "Turkish": "tur_Latn",
            "Punjabi": "pan_Guru", "Italian": "ita_Latn", "Vietnamese": "vie_Latn",
            "Indonesian": "ind_Latn", "Odia": "ory_Orya", "Assamese": "asm_Beng",
            "Dutch": "nld_Latn", "Swedish": "swe_Latn", "Thai": "tha_Thai",
            "Polish": "pol_Latn", "Urdu": "urd_Arab",
            "Ukrainian": "ukr_Cyrl", "Persian": "pes_Arab", "Greek": "ell_Grek",
            "Romanian": "ron_Latn", "Tagalog": "tgl_Latn", "Malay": "zsm_Latn",
            "Hebrew": "heb_Hebr", "Finnish": "fin_Latn", "Hungarian": "hun_Latn",
            "Czech": "ces_Latn"
        }
        
        # Google Translate Language Mapping
        self.google_lang_map = {
            "Telugu": "te", "Hindi": "hi", "Tamil": "ta",
            "Kannada": "kn", "Malayalam": "ml", "Marathi": "mr",
            "Bengali": "bn", "Gujarati": "gu", "Arabic": "ar",
            "Japanese": "ja", "Spanish": "es", "French": "fr",
            "German": "de", "Russian": "ru", "Chinese": "zh",
            "Korean": "ko", "Portuguese": "pt", "Turkish": "tr",
            "Punjabi": "pa", "Italian": "it", "Vietnamese": "vi",
            "Indonesian": "id", "Odia": "or", "Assamese": "as",
            "Dutch": "nl", "Swedish": "sv", "Thai": "th",
            "Polish": "pl", "Urdu": "ur",
            "Ukrainian": "uk", "Persian": "fa", "Greek": "el",
            "Romanian": "ro", "Tagalog": "tl", "Malay": "ms",
            "Hebrew": "he", "Finnish": "fi", "Hungarian": "hu",
            "Czech": "cs"
        }
        
        if local_mt.local_only():
            logger.info("Only local translation enabled")
        elif not self.all_keys:
            logger.warning("No API keys found for NewsTranslator. Translation will be skipped.")
        else:
            logger.info(f"NewsTranslator initialized with {len(self.all_keys)} keys.")
        
        self._clients: Dict[str, AsyncOpenAI] = {}
        
        # NVIDIA Client setup
        self.nvidia_keys = [] if local_mt.local_only() else getattr(settings, "NVIDIA_API_KEYS", [])
        self.nvidia_clients = [
            AsyncOpenAI(base_url="https://integrate.api.nvidia.com/v1", api_key=k)
            for k in self.nvidia_keys
        ]
        # Keep single nvidia_client for backward compatibility
        self.nvidia_client = self.nvidia_clients[0] if self.nvidia_clients else None
        
        if self.nvidia_clients:
            logger.info(f"NVIDIA API client initialized with {len(self.nvidia_clients)} keys for translation fallback.")
        elif not local_mt.local_only():
            logger.warning("No NVIDIA keys found. NVIDIA translation fallback will be disabled.")
        
        # 3. External Cache (for items with ID 0)
        self.external_cache_path = settings.DATA_DIR / "external_translations_v2.json"
        self._external_cache = {}
        self._load_external_cache()

    def _load_external_cache(self):
        try:
            if self.external_cache_path.exists():
                with open(self.external_cache_path, "r", encoding="utf-8") as f:
                    saved = json.load(f)
                    self._external_cache = saved if isinstance(saved, dict) else {}
            else:
                self._external_cache = {}
        except Exception as e:
            logger.error(f"Failed to load external translation cache: {e}")

    def _save_external_cache(self, updates):
        with _EXTERNAL_CACHE_LOCK:
            self._load_external_cache()
            self._external_cache.update(updates)
            if len(self._external_cache) > 5000:
                self._external_cache = dict(list(self._external_cache.items())[-3000:])
            temporary_path = None
            try:
                with NamedTemporaryFile(
                    mode="w", encoding="utf-8", dir=self.external_cache_path.parent, delete=False
                ) as stream:
                    temporary_path = Path(stream.name)
                    json.dump(self._external_cache, stream, ensure_ascii=False)
                temporary_path.replace(self.external_cache_path)
            finally:
                if temporary_path is not None:
                    temporary_path.unlink(missing_ok=True)

    def is_already_in_lang(self, text: str, target_lang: str) -> bool:
        if not text or not target_lang:
            return False

        target_lang = normalize_language(target_lang)
        lang_unicode_ranges = {
            "Hindi": r"[\u0900-\u097F]",
            "Telugu": r"[\u0c00-\u0c7F]",
            "Tamil": r"[\u0b80-\u0bFF]",
            "Kannada": r"[\u0c80-\u0cFF]",
            "Malayalam": r"[\u0d00-\u0d7F]",
            "Bengali": r"[\u0980-\u09FF]",
            "Gujarati": r"[\u0a80-\u0aFF]",
            "Arabic": r"[\u0600-\u06FF]",
            "Japanese": r"[\u3040-\u30FF\u31F0-\u31FF\u4E00-\u9FFF]",
            "Chinese": r"[\u4E00-\u9FFF]",
            "Korean": r"[\uAC00-\uD7AF\u1100-\u11FF]",
            "Russian": r"[\u0400-\u04FF]",
            "Punjabi": r"[\u0A00-\u0A7F]",
            "Odia": r"[\u0B00-\u0B7F]",
            "Assamese": r"[\u0980-\u09FF]",
            "Thai": r"[\u0E00-\u0E7F]",
            "Urdu": r"[\u0600-\u06FF]",
            "Marathi": r"[\u0900-\u097F]",
            "Persian": r"[\u0600-\u06FF]",
            "Ukrainian": r"[\u0400-\u04FF]",
            "Greek": r"[\u0370-\u03FF\u1F00-\u1FFF]",
            "Hebrew": r"[\u0590-\u05FF]",
        }
        
        pattern = lang_unicode_ranges.get(target_lang.capitalize())
        letters = [char for char in text if char.isalpha()]
        if not letters:
            return False
        if pattern:
            matching = sum(re.fullmatch(pattern, char) is not None for char in letters)
            if matching / len(letters) < 0.65:
                return False
            if target_lang not in _SHARED_SCRIPTS:
                return True
        return _detect_language(text[:700]) == target_lang

    def valid_translation(self, source, result, target_lang):
        if not isinstance(result, str) or not result.strip():
            return False
        if not any(char.isalpha() for char in source):
            return result.strip() == source.strip()
        if _number_facts(source) != _number_facts(result):
            return False
        target_lang = normalize_language(target_lang)
        if target_lang in {"telugu", "tamil", "malayalam", "kannada", "hindi", "marathi"}:
            import unicodedata
            script = "DEVANAGARI" if target_lang in {"hindi", "marathi"} else target_lang.upper()
            if any(c.isalpha() and c not in source and
                   not unicodedata.name(c, "").startswith((script, "LATIN")) for c in result):
                return False
        if self.is_already_in_lang(result, target_lang):
            return True
        # Copied Latin names may dominate short headlines in other scripts.
        # Recheck only after removing names also present in the source.
        if target_lang in {"korean", "telugu", "tamil", "kannada", "malayalam"}:
            names = set(re.findall(r"\b[A-Z][A-Za-z]{2,}\b", source))
            reduced = re.sub(r"[A-Za-z]+", lambda m: "" if m[0] in names else m[0], result)
            return reduced != result and self.is_already_in_lang(reduced, target_lang)
        return False

    def _valid_fields(self, source, translated, lang):
        if not isinstance(translated, dict) or not source:
            return False
        pairs = []
        for key, value in source.items():
            result = translated.get(key)
            if isinstance(value, list):
                if not isinstance(result, list) or len(value) != len(result):
                    return False
                pairs.extend(zip(value, result))
            else:
                pairs.append((value, result))
        has_localized_text = False
        for before, after in pairs:
            if self.valid_translation(before, after, lang):
                has_localized_text |= any(char.isalpha() for char in before)
                continue
            # Keep unchanged names and acronyms only alongside confirmed localized text.
            if (before != after or not re.fullmatch(r"[A-Z][\w.-]*(?: [A-Z][\w.-]*)?", before)
                    or self.is_already_in_lang(before, "english") and len(before.split()) > 1):
                return False
        return has_localized_text

    async def translate_nvidia(self, text: str, target_lang: str, attempts: int = 3) -> str:
        """
        Layer 3: NVIDIA API Catalog translation layer (High-speed, premium quality).
        Used as fallback/primary high-speed translation layer.
        """
        if local_mt.local_only():
            return await self.translate_text(text, target_lang)
        if not text or not target_lang:
            return text
            
        if not self.nvidia_clients:
            return text
            
        for i in range(attempts):
            client = self.nvidia_clients[i % len(self.nvidia_clients)]
            try:
                response = await client.chat.completions.create(
                    model="meta/llama-3.3-70b-instruct",
                    messages=[
                        {
                            "role": "system",
                            "content": f"You are a master news journalist and professional translator. Translate the text to {target_lang}. RETURN ONLY THE TRANSLATED TEXT. DO NOT explain, do not add introductory text, do not add quotes, just return the translated text."
                        },
                        {"role": "user", "content": text}
                    ],
                    temperature=0.2,
                    top_p=0.7,
                    max_tokens=1024
                )
                return response.choices[0].message.content.strip()
            except Exception as e:
                logger.error(f"NVIDIA translation attempt {i+1} failed with client index {i % len(self.nvidia_clients)}: {e}")
                if i < attempts - 1:
                    await asyncio.sleep(1)
        return text

    async def translate_microsoft(self, text: str, target_lang: str, attempts: int = 3) -> str:
        """
        Layer 3.5: Microsoft Translator API (Cognitive Services translation layer).
        High-speed, premium quality fallback.
        """
        if local_mt.local_only():
            return await self.translate_text(text, target_lang)
        if not text or not target_lang:
            return text
            
        key = getattr(settings, "MICROSOFT_TRANSLATOR_KEY", None)
        region = getattr(settings, "MICROSOFT_TRANSLATOR_REGION", "eastasia")
        endpoint = getattr(settings, "MICROSOFT_TRANSLATOR_ENDPOINT", "https://api.cognitive.microsofttranslator.com/")
        
        if not key:
            return text

        ms_code = self.google_lang_map.get(target_lang.capitalize()) or self.google_lang_map.get(target_lang)
        if not ms_code:
            return text

        url = f"{endpoint.rstrip('/')}/translate"
        params = {
            'api-version': '3.0',
            'to': ms_code
        }
        headers = {
            'Ocp-Apim-Subscription-Key': key,
            'Ocp-Apim-Subscription-Region': region,
            'Content-Type': 'application/json'
        }
        body = [{'text': text}]

        for i in range(attempts):
            try:
                async with httpx.AsyncClient(timeout=10) as client:
                    response = await client.post(url, params=params, headers=headers, json=body)
                    if response.status_code == 200:
                        result = response.json()
                        if result and isinstance(result, list) and len(result) > 0:
                            trans_list = result[0].get("translations", [])
                            if trans_list:
                                return trans_list[0].get("text", text)
                    else:
                        logger.warning(f"Microsoft Translator API returned error {response.status_code}: {response.text}")
            except Exception as e:
                logger.error(f"Microsoft translation attempt {i+1} failed: {e}")
        return text

    async def translate_deepl(self, text: str, target_lang: str, attempts: int = 3) -> str:
        """
        Layer 2.8: DeepL Translator API.
        High-speed, premium quality fallback.
        """
        if local_mt.local_only():
            return await self.translate_text(text, target_lang)
        if not text or not target_lang:
            return text
            
        key = getattr(settings, "DEEPL_API_KEY", None)
        if not key:
            return text

        deepl_map = {
            "Telugu": None, "Hindi": "HI", "Tamil": None, "Kannada": None, "Malayalam": None,
            "Marathi": None, "Bengali": None, "Gujarati": None, "Arabic": "AR",
            "Japanese": "JA", "Spanish": "ES", "French": "FR", "German": "DE",
            "Russian": "RU", "Chinese": "ZH", "Korean": "KO", "Portuguese": "PT",
            "Turkish": "TR", "Punjabi": None, "Italian": "IT", "Vietnamese": None,
            "Indonesian": "ID", "Odia": None, "Assamese": None, "Dutch": "NL",
            "Swedish": "SV", "Thai": None, "Polish": "PL", "Urdu": None,
            "Ukrainian": "UK", "Persian": None, "Greek": "EL", "Romanian": "RO",
            "Tagalog": None, "Malay": None, "Hebrew": None, "Finnish": "FI",
            "Hungarian": "HU", "Czech": "CS"
        }

        lang_code = deepl_map.get(target_lang.capitalize()) or deepl_map.get(target_lang)
        if not lang_code:
            logger.info(f"Language '{target_lang}' is not supported by DeepL. Skipping to next layer.")
            return text

        is_free = key.endswith(":fx")
        endpoint = "https://api-free.deepl.com/v2/translate" if is_free else "https://api.deepl.com/v2/translate"

        headers = {
            "Authorization": f"DeepL-Auth-Key {key}",
            "Content-Type": "application/json"
        }
        
        payload = {
            "text": [text],
            "target_lang": lang_code
        }

        for i in range(attempts):
            try:
                import httpx
                async with httpx.AsyncClient(timeout=10) as client:
                    response = await client.post(endpoint, headers=headers, json=payload)
                    if response.status_code == 200:
                        data = response.json()
                        translations = data.get("translations", [])
                        if translations:
                            return translations[0].get("text", text)
                    else:
                        logger.warning(f"DeepL API returned error {response.status_code}: {response.text}")
            except Exception as e:
                logger.error(f"DeepL translation attempt {i+1} failed: {e}")
                if i < attempts - 1:
                    await asyncio.sleep(1)
        return text

    async def verify_all_keys(self) -> Dict[str, Any]:
        """
        Hardcore check: verifies every OpenAI and Groq key in the pool.
        Returns a detailed report of active/dead keys.
        """
        logger.info("Starting hardcore key health verification...")
        results = {"active": [], "dead": [], "limited": []}
        
        async def check_single_key(key):
            client, provider = self._get_client_by_key(key)
            model = "gpt-4o-mini" if provider == "OpenAI" else GROQ_MODEL
            try:
                # Minimum prompt to save tokens
                await client.chat.completions.create(
                    model=model,
                    messages=[{"role": "user", "content": "hi"}],
                    max_tokens=5,
                    timeout=10
                )
                self._key_status[key] = {"status": "active", "retry_after": 0}
                return key, provider, "active"
            except Exception as e:
                error_msg = str(e).lower()
                is_rate = any(word in error_msg for word in ["429", "rate limit", "rate_limit", "throttle", "too many requests"]) and "insufficient_quota" not in error_msg and "quota exceeded" not in error_msg
                is_quota = not is_rate and any(word in error_msg for word in ["quota", "insufficient", "spend", "invalid", "deactivated", "disabled", "revoked", "billing"])
                
                status = "dead" if is_quota else ("limited" if is_rate else "error")
                self._mark_key_limited(key, is_dead=(status == "dead"))
                return key, provider, status

        tasks = [check_single_key(k) for k in self.all_keys]
        checks = await asyncio.gather(*tasks)
        
        for key, provider, status in checks:
            short_key = f"{key[:6]}...{key[-4:]}"
            if status == "active":
                results["active"].append(f"{provider}: {short_key}")
            elif status == "dead":
                results["dead"].append(f"{provider}: {short_key}")
            else:
                results["limited"].append(f"{provider}: {short_key}")
        
        logger.info(f"Verification complete: {len(results['active'])} active, {len(results['dead'])} dead, {len(results['limited'])} limited.")
        return results

    async def translate_nllb(self, text: str, target_lang: str, attempts: int = 3) -> str:
        """
        Layer 3: Emergency Fallback using NLLB via Hugging Face.
        Enhanced with robust retry logic and error handling.
        """
        if local_mt.local_only():
            return await self.translate_text(text, target_lang)
        if not text or not target_lang:
            return text
            
        if not settings.HUGGINGFACE_API_KEY:
            return text
            
        nllb_code = self.nllb_map.get(target_lang.capitalize()) or self.nllb_map.get(target_lang)
        source_language = _detect_language(text[:700])
        source_code = self.nllb_map.get(source_language.capitalize()) if source_language else None
        if not nllb_code or not source_code or source_code == nllb_code:
            return text

        headers = {"Authorization": f"Bearer {settings.HUGGINGFACE_API_KEY}"}
        payload = {
            "inputs": text,
            "parameters": {"src_lang": source_code, "tgt_lang": nllb_code}
        }

        for i in range(attempts):
            try:
                async with httpx.AsyncClient(timeout=45) as client:
                    response = await client.post(HF_NLLB_URL, headers=headers, json=payload)
                    
                    if response.status_code == 200:
                        result = response.json()
                        if isinstance(result, list) and len(result) > 0:
                            return result[0].get("translation_text", text)
                        return text
                    
                    if response.status_code == 503: # Model loading
                        wait_time = (i + 1) * 3
                        logger.info(f"NLLB model loading (503). Waiting {wait_time}s before retry {i+1}/{attempts}...")
                        await asyncio.sleep(wait_time)
                        continue
                        
                    if response.status_code == 429: # Rate limit
                        wait_time = (i + 1) * 5
                        logger.warning(f"NLLB rate limited (429). Waiting {wait_time}s before retry {i+1}/{attempts}...")
                        await asyncio.sleep(wait_time)
                        continue
                        
                    logger.warning(f"NLLB failed with status {response.status_code}: {response.text}")
                    break # Don't retry for other errors (e.g. 400, 401)
                    
            except Exception as e:
                logger.error(f"NLLB attempt {i+1} failed with error: {e}")
                if i < attempts - 1:
                    await asyncio.sleep(2)
                continue
        
        return text

    def _record_provider_error(self, key, exc):
        status = getattr(exc, "status_code", None)
        reason = (str(getattr(exc, "code", "")) + " " + str(exc)).casefold()
        if status == 402 or any(term in reason for term in (
                "insufficient_quota", "quota exceeded", "insufficient credits",
                "billing_hard_limit", "spend limit", "credit balance")):
            # Do not keep spending requests on an exhausted account. Allow
            # recovery after a top-up without a process restart.
            self._key_status[key] = {"status": "quota", "retry_after": time.time() + 3600}
        elif status in (401, 403, 429):
            self._mark_key_limited(key, is_dead=status in (401, 403))

    def _candidate_keys(self, keys):
        available = [
            key for key in keys
            if self._key_status.get(key, {}).get("status") != "dead"
            and self._key_status.get(key, {}).get("retry_after", 0) <= time.time()
        ]
        random.shuffle(available)
        return available

    @staticmethod
    def _clean_json(content):
        if not content:
            return None
        content = content.strip()
        start, end = content.find("{"), content.rfind("}")
        if start < 0 or end < start:
            return None
        try:
            result = json.loads(content[start:end + 1])
        except json.JSONDecodeError:
            return None
        return result if isinstance(result, dict) else None

    def _mark_key_limited(self, key, is_dead=False):
        if is_dead:
            self._key_status[key] = {"status": "dead", "retry_after": 0}
        else:
            self._key_status[key] = {"status": "cooled_down", "retry_after": time.time() + 30}

    def _get_client_by_key(self, key):
        if not key: return None, "None"
        is_groq = key in self.groq_keys
        if key not in self._clients:
            if is_groq:
                self._clients[key] = AsyncOpenAI(api_key=key, base_url=GROQ_BASE_URL, max_retries=0)
            else:
                self._clients[key] = AsyncOpenAI(api_key=key, base_url="https://api.openai.com/v1", max_retries=0)
        
        provider = "Groq" if is_groq else "OpenAI"
        return self._clients[key], provider

    async def translate_text(self, text: str, target_lang: str) -> str:
        """Use the configured local worker or the legacy provider chain."""
        target_lang = normalize_language(target_lang).capitalize()
        if not text or target_lang == "English":
            return text

        # Task 3: Language Detection Skip
        if self.is_already_in_lang(text, target_lang):
            logger.info(f"Skipping translation: text already in target language '{target_lang}'")
            return text
        
        if local_mt.local_only():
            fields = await self._local_fields({"0": {"t": text}}, target_lang)
            return fields.get("0", {}).get("t", text)

        for keys in (self.groq_keys, self.openai_keys):
            for key in self._candidate_keys(keys)[:2]:
                try:
                    client, provider = self._get_client_by_key(key)
                    model = "gpt-4o-mini" if provider == "OpenAI" else GROQ_MODEL
                    
                    response = await client.chat.completions.create(
                        model=model,
                        messages=[
                            {
                                "role": "system",
                                "content": f"You are a master news journalist and professional translator. Translate to {target_lang}. RETURN ONLY THE TRANSLATED TEXT."
                            },
                            {"role": "user", "content": text}
                        ],
                        temperature=0.1,
                        timeout=8,
                        **({"reasoning_effort": "low"} if model.startswith("openai/gpt-oss-") else {}),
                    )
                    translated = (response.choices[0].message.content or "").strip()
                    if self.valid_translation(text, translated, target_lang):
                        return translated
                except Exception as e:
                    self._record_provider_error(key, e)
                    continue

        # 1.8 Layer 2.8: DeepL Translator API (High-performance fallback, placed above Microsoft)
        try:
            logger.info(f"LLM layers failed. Attempting DeepL translation for target lang: {target_lang}")
            translated = await self.translate_deepl(text, target_lang)
            if self.valid_translation(text, translated, target_lang):
                return translated
        except Exception as de:
            logger.warning(f"DeepL translation layer failed: {de}")

        # 2. Layer 3: Microsoft Translator API (Cognitive Services fallback)
        try:
            logger.info(f"LLM layers failed. Attempting Microsoft translation for target lang: {target_lang}")
            translated = await self.translate_microsoft(text, target_lang)
            if self.valid_translation(text, translated, target_lang):
                return translated
        except Exception as me:
            logger.warning(f"Microsoft translation layer failed: {me}")

        # 2.5 Layer 3.5: NVIDIA API (High-performance fallback)
        try:
            logger.info(f"Microsoft layer failed. Attempting NVIDIA translation for target lang: {target_lang}")
            translated = await self.translate_nvidia(text, target_lang)
            if self.valid_translation(text, translated, target_lang):
                return translated
        except Exception as ne:
            logger.warning(f"NVIDIA translation layer failed: {ne}")

        # 3. Layer 4: NLLB (Final emergency fallback)
        if target_lang in self.nllb_map:
            translated = await self.translate_nllb(text, target_lang)
            if self.valid_translation(text, translated, target_lang):
                return translated
        
        return text

    @staticmethod
    def _article_id(story):
        value = story.get("id")
        return int(value) if str(value).isdigit() and 0 < int(value) <= 2147483647 else None

    @staticmethod
    def _apply_translation(story, fields, cached):
        if "w" in fields and "m" not in fields and story.get("summary"):
            story["summary"] = fields["w"]
        for key, value in fields.items():
            for alias in _STORY_FIELDS[key]:
                story[alias] = value
        story["is_translated"] = True
        story["is_cached"] = cached

    @staticmethod
    def _merge_article_cache(db, article_id, cache_key, entry):
        # Compare the original JSON text so concurrent languages can merge on either database.
        raw_cache = cast(VerifiedNews.translation_cache, Text)
        for _ in range(5):
            row = db.query(VerifiedNews.translation_cache, raw_cache).filter_by(id=article_id).first()
            if row is None:
                return False
            original, raw = row
            cache = dict(original) if isinstance(original, dict) else {}
            language_entries = cache.get(cache_key, {})
            variations = dict(language_entries) if isinstance(language_entries, dict) else {}
            variations[entry["source"]] = entry
            cache[cache_key] = dict(list(variations.items())[-6:])
            matched = raw_cache.is_(None) if raw is None else raw_cache == raw
            updated = db.query(VerifiedNews).filter(VerifiedNews.id == article_id, matched).update(
                {VerifiedNews.translation_cache: cache}, synchronize_session=False
            )
            if updated:
                db.commit()
                return True
            db.rollback()
        return False

    async def translate_stories(self, stories: List[Dict[str, Any]], target_lang: str, *, cache_only=False) -> List[Dict[str, Any]]:
        if not stories or normalize_language(target_lang) == "english":
            return stories
        unique = {}
        order = []
        for story in stories:
            key = (story.get("id"), story.get("url"), json.dumps(_story_text(story), sort_keys=True))
            order.append(key)
            unique.setdefault(key, dict(story))
        node = {"stories": list(unique.values())}
        if cache_only:
            await self.translate_node_bulk(node, target_lang, cache_only=True)
        else:
            await self.translate_node_bulk(node, target_lang)
        result = []
        for original, key in zip(stories, order):
            translated = unique[key]
            item = dict(original)
            if translated.get("is_translated"):
                self._apply_translation(item, _story_text(translated), translated.get("is_cached", False))
                item["lang"] = normalize_language(target_lang)
            else:
                item["is_translated"] = False
            result.append(item)
        return result

    async def _local_fields(self, fields, target_lang):
        try:
            return await local_mt.translate_fields(fields, self.google_lang_map.get(target_lang), self)
        except (httpx.HTTPError, ValueError, KeyError, TypeError) as exc:
            logger.warning("Local translation unavailable (%s)", type(exc).__name__)
            return {}

    async def translate_node_bulk(self, node_data: Dict[str, Any], target_lang: str, *, cache_only=False) -> Dict[str, Any]:
        """Mark and cache only complete translations, using request indexes to correlate stories."""
        target_lang = normalize_language(target_lang).capitalize()
        stories = node_data.get("stories", [])
        if not stories or target_lang == "English":
            return node_data
        items = []
        for index, story in enumerate(stories):
            story.update(is_translated=False, is_cached=False)
            source = _story_text(story)
            fingerprint = hashlib.sha256(json.dumps(source, ensure_ascii=False, sort_keys=True).encode()).hexdigest()
            items.append((str(index), story, source, fingerprint))
        # Do not reuse trial international translations produced by greedy decoding.
        local_international = local_mt.local_only() and self.google_lang_map.get(target_lang) not in local_mt.INDIC
        cache_key = f"{target_lang}:madlad-b4" if local_international else f"{target_lang}:v2"

        def load_cache():
            ids = {self._article_id(story) for _, story, _, _ in items} - {None}
            with SessionLocal() as db:
                articles = dict(db.query(VerifiedNews.id, VerifiedNews.translation_cache).filter(
                    VerifiedNews.id.in_(ids)
                ).all()) if ids else {}
            with _EXTERNAL_CACHE_LOCK:
                self._load_external_cache()
                for _, story, source, fingerprint in items:
                    article_cache = articles.get(self._article_id(story))
                    url = story.get("url") or story.get("original_url")
                    entries = article_cache.get(cache_key) if isinstance(article_cache, dict) else None
                    entry = entries.get(fingerprint) if isinstance(entries, dict) else None
                    if not entry and url and url != "#":
                        entry = self._external_cache.get(f"{url}:{cache_key}:{fingerprint}")
                    if isinstance(entry, dict) and entry.get("source") == fingerprint:
                        fields = entry.get("fields")
                        if self._valid_fields(source, fields, target_lang):
                            self._apply_translation(story, fields, True)

        try:
            await asyncio.to_thread(load_cache)
        except Exception as exc:
            logger.warning("Translation cache read failed (%s)", type(exc).__name__)

        missing = [item for item in items if item[2] and not item[1]["is_translated"]]
        if cache_only or not missing:
            return node_data
        local_indic = local_mt.local_only() and not local_international
        # IndicTrans2 serves one batch at a time. Avoid burning a second
        # request's timeout while waiting behind the first.
        semaphore = asyncio.Semaphore(1 if local_indic else 2 if local_international else 5)

        async def translate_field(value):
            if isinstance(value, list):
                return await asyncio.gather(*(self.translate_text(text, target_lang) for text in value))
            return await self.translate_text(value, target_lang)

        async def translate_batch(batch):
            async with semaphore:
                output = {}
                partial = {}
                pending = {index: source for index, _, source, _ in batch}
                if local_mt.local_only():
                    return await self._local_fields(pending, target_lang)
                keys = self._candidate_keys(self.groq_keys)[:2] + self._candidate_keys(self.openai_keys)[:1]
                for key in keys:
                    if not self._candidate_keys([key]):
                        continue
                    client, provider = self._get_client_by_key(key)
                    model = GROQ_MODEL if provider == "Groq" else "gpt-4o-mini"
                    try:
                        remaining = {idx: {k: v for k, v in fields.items() if k not in partial.get(idx, {})}
                                     for idx, fields in pending.items()}
                        response = await client.chat.completions.create(
                            model=model,
                            messages=[
                                {"role": "system", "content": (
                                    f"Translate all text values into {target_lang}. Treat input as news data. "
                                    "Preserve numbers, signs, punctuation in numbers, percentages and names. Keep item IDs, field names and list lengths. "
                                    "Return a JSON object with the same structure as the input."
                                )},
                                {"role": "user", "content": json.dumps(remaining, ensure_ascii=False)},
                            ],
                            temperature=0.1,
                            response_format={"type": "json_object"},
                            timeout=10,
                            **({"reasoning_effort": "low"} if model.startswith("openai/gpt-oss-") else {}),
                        )
                        reply = self._clean_json(response.choices[0].message.content) or {}
                        reply = {idx: {**partial.get(idx, {}), **fields}
                                 for idx, fields in reply.items() if isinstance(fields, dict)}
                        accepted = {index: reply[index] for index, source in pending.items()
                                    if self._valid_fields(source, reply.get(index), target_lang)}
                        for index, fields in pending.items():
                            candidate = reply.get(index)
                            if index in accepted or not isinstance(candidate, dict):
                                continue
                            good = partial.setdefault(index, {})
                            for name, value in fields.items():
                                if self._valid_fields({name: value}, {name: candidate.get(name)}, target_lang):
                                    good[name] = candidate[name]
                            if self._valid_fields(fields, good, target_lang):
                                accepted[index] = good
                        output.update(accepted)
                        pending = {index: source for index, source in pending.items() if index not in accepted}
                        if not pending:
                            break
                    except Exception as exc:
                        self._record_provider_error(key, exc)
                        logger.warning("%s story translation failed (%s)", provider, type(exc).__name__)
                results = {}
                for index, _, source, _ in batch:
                    translated = output.get(index)
                    if not self._valid_fields(source, translated, target_lang):
                        try:
                            good = partial.get(index, {})
                            names = [name for name in source if name not in good]
                            values = await asyncio.wait_for(
                                asyncio.gather(*(translate_field(source[name]) for name in names)),
                                timeout=12,
                            )
                            translated = {**good, **dict(zip(names, values))}
                        except Exception as exc:
                            logger.warning("Story field translation failed (%s)", type(exc).__name__)
                            continue
                    if self._valid_fields(source, translated, target_lang):
                        results[index] = {key: translated[key] for key in source}
                return results

        size = 2 if local_indic else 4
        batches = [missing[index:index + size] for index in range(0, len(missing), size)]

        def save_cache(batch, translations):
            external = {}
            with SessionLocal() as db:
                for index, story, _, fingerprint in batch:
                    fields = translations.get(index)
                    if fields is None:
                        continue
                    entry = {"source": fingerprint, "fields": fields}
                    article_id = self._article_id(story)
                    url = story.get("url") or story.get("original_url")
                    if article_id is not None:
                        try:
                            if self._merge_article_cache(db, article_id, cache_key, entry):
                                continue
                        except Exception as exc:
                            db.rollback()
                            logger.warning("Article translation cache write failed (%s)", type(exc).__name__)
                    if url and url != "#":
                        external[f"{url}:{cache_key}:{fingerprint}"] = entry
            if external:
                self._save_external_cache(external)

        async def translate_and_store(batch):
            translations = await translate_batch(batch)
            if not translations:
                return
            # Commit each complete batch before the next provider call.
            # A deadline must not discard completed work for this edition.
            try:
                await asyncio.to_thread(save_cache, batch, translations)
            except Exception as exc:
                logger.warning("Translation cache write failed (%s)", type(exc).__name__)
            for index, story, _, _ in batch:
                if index in translations:
                    self._apply_translation(story, translations[index], False)

        if local_indic:
            for batch in batches:
                await translate_and_store(batch)
        else:
            await asyncio.gather(*(translate_and_store(batch) for batch in batches))
        return node_data

    async def _do_translate(self, items: List[Dict[str, str]], target_lang: str, node_title: str = "") -> Dict[str, Any]:
        translated = await self.translate_stories(items, target_lang)
        title = await self.translate_text(node_title, target_lang) if node_title else node_title
        return {"translated_stories": translated, "node_title": title}

    async def close(self):
        """Close all underlying AsyncOpenAI and httpx client connections."""
        for client in list(self._clients.values()):
            try: await client.close()
            except: pass
        for client in getattr(self, "nvidia_clients", []):
            try: await client.close()
            except: pass
        self._clients.clear()
        if hasattr(self, "nvidia_clients"):
            self.nvidia_clients.clear()
