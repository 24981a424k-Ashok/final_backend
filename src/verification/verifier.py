from urllib.parse import urlsplit
import logging
import os
import time
from typing import List, Set
from datetime import datetime, timedelta
from sqlalchemy.orm import Session
from sqlalchemy import or_, func

from src.database.models import RawNews, VerifiedNews
from src.config.settings import MIN_CREDIBILITY_SCORE

logger = logging.getLogger(__name__)

# Global flag to avoid repeated failed import attempts
_SBERT_INITIALIZED = False
_HAS_SBERT = False

def _check_sbert():
    global _SBERT_INITIALIZED, _HAS_SBERT
    if _SBERT_INITIALIZED:
        return _HAS_SBERT
    
    try:
        import sentence_transformers
        _HAS_SBERT = True
    except Exception:
        _HAS_SBERT = False
    
    _SBERT_INITIALIZED = True
    return _HAS_SBERT

# Global cache for the transformer model to avoid redundant loading
_CACHED_MODEL = None
# One generation per scheduler process. Only retain vectors for current texts.
_EMBEDDING_LIMIT = 8192
_previous_embeddings = (None, {})


def _recent_embeddings(model, texts):
    import torch
    global _previous_embeddings
    previous_model, cached = _previous_embeddings
    if previous_model is not model:
        cached = {}
    missing = list(dict.fromkeys(text for text in texts if text not in cached))
    fresh = {}
    if missing:
        vectors = model.encode(missing, convert_to_tensor=True)
        fresh = dict(zip(missing, vectors, strict=True))
    # Always preserve the database order and duplicate positions. A title or
    # excerpt edit changes the key, so the old vector cannot mask new content.
    result = torch.stack([cached[t] if t in cached else fresh[t] for t in texts])
    # A tensor slice would otherwise keep an arbitrarily large batch alive.
    retained = result[:_EMBEDDING_LIMIT].detach().clone()
    _previous_embeddings = (model, dict(zip(texts[:_EMBEDDING_LIMIT], retained)))
    return result


class VerificationEngine:
    def __init__(self, use_strict_mode: bool = False):
        self.use_strict_mode = use_strict_mode
        self.credibility_map = {
            "bbc-news": 0.95,
            "reuters": 0.95,
            "associated-press": 0.95,
            "techcrunch": 0.85,
            "the-verge": 0.80,
            "cnn": 0.85,
            "wired": 0.82,
            "arstechnica": 0.85, 
            "engadget": 0.75,
            "fox-news": 0.70,
            "google-news": 0.60,
            "ndtv": 0.75,
            "times-of-india": 0.75,
            "the-hindu": 0.90,
            "x": 0.85,
            "twitter": 0.85,
            "generic": 0.4
        }
        
        global _CACHED_MODEL
        self.model = _CACHED_MODEL
        
        # Check if SBERT is explicitly disabled (Useful for Railway/constrained environments)
        disable_sbert = os.getenv("DISABLE_SBERT", "false").lower() == "true"
        enable_sbert = os.getenv("ENABLE_SBERT", "true").lower() == "true" and not disable_sbert
        
        is_huggingface = os.getenv("SPACE_ID") is not None
        
        if is_huggingface and os.getenv("ENABLE_SBERT") is None and not disable_sbert:
            logger.info("Running on Hugging Face Space. Disabling heavy Intelligence Engine to save RAM.")
            enable_sbert = False

        if enable_sbert and self.model is None and _check_sbert():
            try:
                from sentence_transformers import SentenceTransformer
                # Load a lightweight model
                logger.info("Initializing Intelligence Engine (SentenceTransformer)... this may take a moment.")
                _CACHED_MODEL = SentenceTransformer('all-MiniLM-L6-v2') 
                self.model = _CACHED_MODEL
                logger.info("Intelligence Engine active.")
            except Exception as e:
                logger.error(f"Failed to load Intelligence Engine: {e}")
                self.model = None
        elif not enable_sbert:
            logger.info("Intelligence Engine (SBERT) is disabled via configuration.")
            self.model = None

    def verify_batch(self, session: Session, article_ids: List[int]) -> int:
        """
        Process a batch of raw news articles, verify them, and promote to VerifiedNews.
        Returns count of verified articles.
        """
        verified_count = 0
        
        cutoff = datetime.utcnow() - timedelta(days=2)
        existing_news = session.query(
            VerifiedNews.title, func.substr(VerifiedNews.content, 1, 200)
        ).filter(VerifiedNews.published_at >= cutoff).all()
        existing_titles = [title or "" for title, _ in existing_news]
        existing_embeddings = None
        if self.model and existing_news:
            texts = [(title or "") + " " + (excerpt or "") for title, excerpt in existing_news]
            existing_embeddings = _recent_embeddings(self.model, texts)

        for art_id in article_ids:
            article = session.query(RawNews).filter(RawNews.id == art_id).first()
            if not article:
                continue
            
            # --- 1. Credibility Check ---
            source_id = article.source_id or "generic"
            # Normalize source_id if needed
            lookup_id = source_id.split('-')[0] if '-' in source_id else source_id
            score = self.credibility_map.get(lookup_id, self.credibility_map.get(source_id, self.credibility_map["generic"]))
            
            # Judge the actual host, keeping official suffixes specific.
            try:
                url = urlsplit(article.url or "")
                host = (url.hostname or "").lower().rstrip(".") if url.scheme in ("http", "https") else ""
            except ValueError:
                host = ""
            if host.endswith((".gov", ".gov.in", ".gov.uk", ".gov.au", ".edu", ".edu.in", ".edu.au", ".ac.uk")):
                score = 1.0
            
            article.verification_score = score
            article.is_verified = score >= MIN_CREDIBILITY_SCORE
            
            if not article.is_verified:
                article.processed = True
                continue

            # --- 2. Deduplication ---
            is_dupe = False
            
            # A. Exact Title/URL Match (handled partly in collection, but good to be safe)
            if article.title in existing_titles:
                is_dupe = True
                logger.info(f"Duplicate found (Exact Title): {article.title}")

            # B. Semantic Similarity (with Algorithm Fallback)
            if not is_dupe:
                if self.model and existing_embeddings is not None and len(existing_embeddings) > 0:
                    try:
                        from sentence_transformers import util
                        text_to_check = article.title + " " + (article.content[:200] if article.content else "")
                        new_emb = self.model.encode(text_to_check, convert_to_tensor=True)
                        cosine_scores = util.cos_sim(new_emb, existing_embeddings)
                        best_score = cosine_scores.max().item()
                        if best_score > 0.85:
                            is_dupe = True
                            logger.info(f"Duplicate found (Semantic {best_score:.2f}): {article.title}")
                    except Exception as e:
                        logger.warning(f"Semantic deduplication failed, using fallback: {e}")
                
                # B2. LIGHTWEIGHT FALLBACK: Jaccard Similarity (Word Overlap)
                if not is_dupe and not self.model and existing_titles:
                    try:
                        new_tokens = set((article.title or "").lower().split())
                        for ex_title in existing_titles:
                            ex_tokens = set(ex_title.lower().split())
                            if not new_tokens or not ex_tokens: continue
                            intersection = len(new_tokens.intersection(ex_tokens))
                            union = len(new_tokens.union(ex_tokens))
                            jaccard = intersection / union
                            if jaccard > 0.6: # Threshold for 60% word overlap
                                is_dupe = True
                                logger.info(f"Duplicate found (Jaccard Fallback {jaccard:.2f}): {article.title}")
                                break
                    except Exception as e:
                        logger.error(f"Fallback deduplication failed: {e}")

            if is_dupe:
                article.processed = True
                # We could mark it as 'duplicate' in DB if we had a status field
                continue

            # --- 3. Promote to VerifiedNews ---
            verified_news = VerifiedNews(
                raw_news_id=article.id,
                title=article.title,
                content=article.content or article.description or "",
                published_at=article.published_at,
                credibility_score=score,
                category="General",
                country=article.country
            )
            session.add(verified_news)
            
            # Update local cache for next item in THIS batch
            existing_titles.append(article.title)
            # (Updating embeddings iteratively is complex without re-stacking, skipping for this iteration)
            
            verified_count += 1
            article.processed = True
        
        try:
            session.commit()
            return verified_count
        except Exception as e:
            logger.error(f"Error during verification batch: {e}")
            session.rollback()
            return 0
