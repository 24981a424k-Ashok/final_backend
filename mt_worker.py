"""Single-process, private-network CTranslate2 worker. Never publishes a host port."""
import json
import os
import re
from collections import OrderedDict
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import BoundedSemaphore, Lock

import ctranslate2
import sentencepiece as sp
from src.utils.indic_codes import INDIC

kind = os.environ["MODEL_KIND"]
if kind not in ("indic", "madlad"):
    raise RuntimeError("Unknown model")
indic = kind == "indic"
if indic:
    from indicnlp.transliterate.unicode_transliterate import UnicodeIndicTransliterator
    from indicnlp.tokenize.indic_detokenize import trivial_detokenize
    src = sp.SentencePieceProcessor(model_file="/model/vocab/model.SRC")
    tgt = sp.SentencePieceProcessor(model_file="/model/vocab/model.TGT")
else:
    from src.utils.mt_quality import checked_choice, alternate
    src = tgt = sp.SentencePieceProcessor(model_file="/model/spiece.model")
model = ctranslate2.Translator("/model", device="cpu", compute_type="int8",
                               intra_threads=1 if indic else 2, inter_threads=1)
cache = OrderedDict()


def reverse(choices):
    inputs = [src.encode("<2en> " + text, out_type=str) + ["</s>"] for text in choices]
    if any(len(row) > 384 for row in inputs):
        return [""] * len(choices)
    results = model.translate_batch(inputs, beam_size=1, max_input_length=384, max_decoding_length=320)
    return [tgt.decode(r.hypotheses[0]) if len(r.hypotheses[0]) < 319 else "" for r in results]


def indic_parts(sentence):
    # Split before inference using the actual tokenizer. Keep numbers, names
    # and punctuation intact. Never truncate an unsplittable token.
    stack = [sentence]
    pieces = []
    while stack:
        part = stack.pop()
        if len(src.encode(part, out_type=str)) <= 248:
            pieces.append(part)
            continue
        spaces = [m for m in re.finditer(r"\s+", part)
                  if len(part) // 5 <= m.start() <= 4 * len(part) // 5]
        if not spaces or len(stack) + len(pieces) >= 63:
            return []
        cut = min(spaces, key=lambda m: (part[m.start()-1] not in ";,:.!?",
                                         abs(m.start() - len(part) // 2)))
        stack.extend((part[cut.end():], part[:cut.start()]))
    return pieces


def generate(lang, texts):
    # Split long articles on sentence boundaries. Reject oversized sentences
    # and unfinished outputs instead of silently storing truncated content.
    chunks = [re.split(r"(?<=[.!?])\s+", s.strip()) for s in texts]
    if indic:
        for i, sentences in enumerate(chunks):
            parts = []
            for sentence in sentences:
                split = indic_parts(sentence)
                if not split or len(parts) + len(split) > 256:
                    parts = []
                    break
                parts.extend(split)
            chunks[i] = parts
    if sum(map(len, chunks)) > 256:
        raise ValueError("too many sentences")
    pending = list(dict.fromkeys(s for parts in chunks for s in parts if (lang, s) not in cache))
    resolved = {s: cache[lang, s] for parts in chunks for s in parts if (lang, s) in cache}
    inputs = []
    indices = {}
    for text in pending:
        indices[text] = []
        variants = [text] if indic else dict.fromkeys([text, alternate(text, lang)])
        for variant in variants:
            tokens = (["eng_Latn", INDIC[lang]] + src.encode(variant, out_type=str) if indic
                      else src.encode(f"<2{lang}> {variant}", out_type=str) + ["</s>"])
            if len(tokens) > 250:
                raise ValueError("input too long")
            indices[text].append(len(inputs))
            inputs.append(tokens)
    if inputs:
        beams = 1 if indic else 4
        outputs = model.translate_batch(inputs, beam_size=beams, num_hypotheses=beams,
                                        max_batch_size=8, max_input_length=256, max_decoding_length=320)
        for text in pending:
            candidates = [tgt.decode(seq).strip() for i in indices[text]
                          for seq in outputs[i].hypotheses if 0 < len(seq) < 319]
            if indic:
                if not candidates:
                    resolved[text] = None
                    continue
                result = UnicodeIndicTransliterator.transliterate(candidates[0], "hi", lang)
                result = trivial_detokenize(result, lang)
                if lang == "or":
                    result = result.replace(chr(0xb2f)+chr(0xb3c), chr(0xb5f))
            else:
                result = checked_choice(text, lang, candidates, reverse)
                if not result:
                    # Reject the entire affected field, never just drop a sentence.
                    resolved[text] = None
                    continue
            resolved[text] = result
            cache[lang, text] = result
            if len(cache) > 2048:
                cache.popitem(last=False)
    return [" ".join(resolved[s] for s in parts) if all(resolved[s] for s in parts) else ""
            for parts in chunks]


# Health checks must not queue behind inference. Serialize access to the
# model and its LRU cache, and cap queued translations on a small VPS.
_slots = BoundedSemaphore(4)
_inference = Lock()


class Handler(BaseHTTPRequestHandler):
    timeout = 5

    def do_GET(self):
        self.send_response(200 if self.path == "/health" else 404)
        self.end_headers()

    def do_POST(self):
        try:
            size = int(self.headers.get("Content-Length", 0))
            if self.path != "/translate" or not 0 < size <= 131072:
                raise ValueError()
            data = json.loads(self.rfile.read(size))
            texts, lang = data["texts"], data["lang"]
            if not re.fullmatch("[a-z]{2}", lang) or (lang in INDIC) != indic:
                raise ValueError()
            if not isinstance(texts, list) or not 1 <= len(texts) <= 24 or any(
                    not isinstance(t, str) or not t.strip() or len(t) > 8192 for t in texts):
                raise ValueError()
            if not _slots.acquire(blocking=False):
                return self.send_error(503, "Translation queue full")
            try:
                with _inference:
                    result = json.dumps({"results": generate(lang, texts)}).encode()
            finally:
                _slots.release()
        except (TypeError, ValueError, KeyError):
            return self.send_error(422)
        except RuntimeError:
            return self.send_error(503)
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(result)))
        self.end_headers()
        self.wfile.write(result)


ThreadingHTTPServer.request_queue_size = 32
ThreadingHTTPServer(("0.0.0.0", 8090), Handler).serve_forever()
