from datetime import datetime, timedelta
import json
import logging
import random
import re
from typing import List, Dict, Any
from sqlalchemy.orm import Session
from src.database.models import VerifiedNews, DailyDigest, RawNews
from src.database.locking import transaction_lock
from sqlalchemy import func
from src.config.countries import COUNTRY_REGISTRY, normalize_country

logger = logging.getLogger(__name__)

class DigestGenerator:
    def __init__(self):
        pass

    async def create_daily_digest(self, session: Session) -> Dict[str, Any]:
        """Generate the comprehensive daily intelligence digest."""
        # 1. Fetch Top 600 Global verified news
        global_news = session.query(VerifiedNews).filter(VerifiedNews.archived_at.is_(None)).order_by(VerifiedNews.created_at.desc()).limit(600).all()
        
        # Keep regional coverage with one ranked query across all editions.
        ranked = session.query(
            VerifiedNews.id,
            func.row_number().over(partition_by=func.lower(VerifiedNews.country),
                                   order_by=VerifiedNews.id.desc()).label("position")
        ).filter(VerifiedNews.archived_at.is_(None), VerifiedNews.is_fake.is_not(True),
                 VerifiedNews.country.is_not(None)).subquery()
        regional_news = session.query(VerifiedNews).join(ranked, ranked.c.id == VerifiedNews.id).filter(
            ranked.c.position <= 20
        ).order_by(VerifiedNews.id.desc()).all()

        # Merge and deduplicate by ID and Title Similarity
        seen_ids = set()
        seen_titles = set()
        recent_news = []
        cutoff = datetime.utcnow() - timedelta(hours=48)
        for n in global_news + regional_news:
            timestamp = n.published_at or n.created_at
            if timestamp and timestamp.replace(tzinfo=None) < cutoff:
                continue
            # Clean title for deduplication
            title_clean = "".join(filter(str.isalnum, (n.title or "").lower()))
            if not n.is_fake and n.id not in seen_ids and title_clean not in seen_titles:
                recent_news.append(n)
                seen_ids.add(n.id)
                seen_titles.add(title_clean)
        
        logger.info(f"Digest: Fetched {len(recent_news)} articles (Global: {len(global_news)}, Regional: {len(regional_news)}) after deduplication")
        logger.info(f"recent_news count: {len(recent_news)}")
        countries_found = [n.country for n in recent_news if n.country]
        logger.info(f"Countries in recent_news: {set(countries_found)}")
        
        # Generate Breaking News (NEW)
        breaking_news_items = []
        try:
            from src.analysis.breaking_news_analyzer import BreakingNewsAnalyzer
            from src.database.models import BreakingNews
            
            breaking_analyzer = BreakingNewsAnalyzer()
            
            # FIXED: Get most recent news for breaking analysis (last 6 hours only, not 30 days)
            cutoff_time = datetime.utcnow() - timedelta(hours=6)
            fresh_news = session.query(VerifiedNews).filter(
                VerifiedNews.created_at >= cutoff_time, VerifiedNews.archived_at.is_(None), VerifiedNews.is_fake.is_not(True)
            ).order_by(VerifiedNews.created_at.desc()).limit(100).all()
            
            # Fallback: if last 6h is empty, use last 24h (graceful degradation)
            if not fresh_news:
                cutoff_time = datetime.utcnow() - timedelta(hours=24)
                fresh_news = session.query(VerifiedNews).filter(
                    VerifiedNews.created_at >= cutoff_time, VerifiedNews.archived_at.is_(None), VerifiedNews.is_fake.is_not(True)
                ).order_by(VerifiedNews.created_at.desc()).limit(200).all()
            
            if fresh_news:
                articles_to_analyze = []
                for n in fresh_news:
                    articles_to_analyze.append({
                        "id": n.id,
                        "title": n.title,
                        "content": n.content,
                        "source_name": n.raw_news.source_name if n.raw_news else "Unknown",
                        "published_at": n.published_at,
                        "url_to_image": n.image_url,
                        "url": n.raw_news.url if n.raw_news else "#",
                        "country": n.country
                    })
                
                breaking_results = await breaking_analyzer.analyze_breaking_batch(articles_to_analyze)
                
                # Never describe every regular headline as breaking.
                unique_breaking = {}
                for row in breaking_results or []:
                    origin = row.get("original_article") or {}
                    if origin.get("id") and row.get("classification") in ("Breaking News", "Developing News", "Breaking"):
                        unique_breaking.setdefault(origin["id"], row)
                breaking_results = list(unique_breaking.values())

                # Save to database and prepare for digest
                for result in breaking_results[:150]:  # Up to 150 items
                    original = result.get("original_article", {})
                    news_id = original.get("id")
                    
                    if news_id:
                        # Check if already exists
                        existing = session.query(BreakingNews).filter(
                            BreakingNews.verified_news_id == news_id
                        ).first()
                        
                        if not existing:
                            breaking_entry = BreakingNews(
                                verified_news_id=news_id,
                                classification=result.get("classification"),
                                breaking_headline=result.get("breaking_headline"),
                                what_happened=result.get("what_happened", []),
                                why_matters=result.get("why_matters"),
                                next_updates=result.get("next_updates", []),
                                confidence_level=result.get("confidence_level"),
                                impact_score=result.get("impact_score", 5),
                                recency_minutes=result.get("recency_minutes", 0),
                                url=original.get("url", "#"),
                                image_url=original.get("url_to_image")
                            )
                            session.add(breaking_entry)
                    
                    # Add to digest list
                    breaking_news_items.append({
                        "id": news_id,
                        "classification": result.get("classification"),
                        "headline": result.get("breaking_headline") or original.get("title"),
                        "title": result.get("breaking_headline") or original.get("title"),
                        "source_name": original.get("source_name"),
                        "bullets": result.get("what_happened") or [],
                        "what_happened": result.get("what_happened", []),
                        "why_matters": result.get("why_matters"),
                        "next_updates": result.get("next_updates", []),
                        "confidence": result.get("confidence_level"),
                        "impact_score": result.get("impact_score", 5),
                        "time_ago": f"{result.get('recency_minutes', 0)} min ago",
                        "url": original.get("url", "#"),
                        "image_url": original.get("url_to_image"),
                        "country": original.get("country") or (original.get("original_article", {}).get("country") if isinstance(original, dict) else None)
                    })
                
                session.commit()
                logger.info(f"Generated {len(breaking_news_items)} breaking news items.")
        except Exception as e:
            logger.error(f"Breaking news generation failed: {e}")
            breaking_news_items = []
        
        if not recent_news:
            logger.info("No news found for digest. Returning empty state.")
            return {
                "date": datetime.utcnow().strftime("%Y-%m-%d"),
                "top_stories": [],
                "twitter_intelligence": [],
                "trending_news": [],
                "brief": [],
                "categories": {},
                "insight": "System Initializing. Collecting global intelligence...",
                "generated_at": datetime.utcnow().isoformat()
            }

        # Ranking logic: Manual articles (score 100) ALWAYS come first.
        def calculate_rank_score(n):
            base_score = n.impact_score or 5
            # Manual articles get a massive boost to stay at the absolute top
            if base_score >= 100:
                return 1000 + base_score 
            
            score = base_score + (n.credibility_score or 0.5) * 2
            if n.published_at:
                age = (datetime.utcnow() - n.published_at).total_seconds() / 3600
                if age < 4: score += 5
            return score

        # Leave editorial priority and credibility intact. A missing image
        # must not keep a newer, equally ranked report out of its country slot.
        def rank(story):
            timestamp = story.published_at or story.created_at or datetime.min
            return (calculate_rank_score(story), timestamp.replace(tzinfo=None),
                    bool(story.image_url), story.id or 0)

        sorted_news = sorted(recent_news, key=rank, reverse=True)

        # Take one ranked story from each edition before taking seconds.
        from collections import defaultdict
        editions = defaultdict(list)
        for story in sorted_news:
            if story.category == "AI Tech":
                continue
            edition = normalize_country(story.country)[3] or "global"
            editions[edition].append(story)
        top_10_pool = []
        for depth in range(50):
            row = [stories[depth] for stories in editions.values() if len(stories) > depth]
            top_10_pool.extend(row)
            if len(top_10_pool) >= 50 or not row:
                break

        # 2. Categories
        mandatory_categories = [
            "Breaking News", "Politics", "Business & Economy", "Sports", 
            "Technology", "AI & Machine Learning", "World News", "India / Local News",
            "Science & Health", "Education", "Entertainment",
            "Environment & Climate", "Lifestyle & Wellness", "Defense & Security"
        ]
        categories = {cat: [] for cat in mandatory_categories}
        countries = {"India": [], "USA": [], "Japan": [], "UK": [], "Singapore": [], "Global": []}

        # 2.A Populate Countries from ALL recent news (not just top 400)
        for n in recent_news:
            country_code = str(n.country).lower().strip() if n.country else None
            if not country_code:
                continue
            
            name = normalize_country(country_code)[0]
            # Debug log
            if country_code in ['in', 'us']:
                logger.info(f"Digest Match Found: {n.title[:30]}... -> Code: {country_code} -> Name: {name}")
            
            item_data = {
                "id": n.id,
                "title": n.title,
                "url": n.raw_news.url if n.raw_news else "#",
                "source_name": n.raw_news.source_name if n.raw_news else "Verified Source",
                "why": n.why_it_matters,
                "affected": n.who_is_affected or "",
                "tags": n.impact_tags or [],
                "bias": n.bias_rating or "",
                "image_url": n.image_url,
                "bullets": n.summary_bullets or [n.title],
                "country": name,
                "lang": n.lang or "english",
                "category": n.category,
                "published_at": n.published_at.isoformat() if n.published_at else None,
                "analysis": n.analysis # INCLUDE FULL ANALYSIS FOR HEALING LOGIC
            }
            
            if name not in countries:
                countries[name] = []
            countries[name].append(item_data)

        # 2.B Populate Categories (Increased pool for better fill)
        for n in sorted_news[:600]:
            cat = n.category or "Breaking News"
            
            item_data = {
                "id": n.id,
                "title": n.title,
                "url": n.raw_news.url if n.raw_news else "#",
                "source_name": n.raw_news.source_name if n.raw_news else "Verified Source",
                "why": n.why_it_matters,
                "affected": n.who_is_affected or "",
                "tags": n.impact_tags or [],
                "bias": n.bias_rating or "",
                "image_url": n.image_url,
                "bullets": n.summary_bullets or [n.title],
                "country": n.country or "Global",
                "published_at": n.published_at.isoformat() if n.published_at else None,
                "analysis": n.analysis # INCLUDE FULL ANALYSIS FOR HEALING LOGIC
            }

            # Strict Business Filtering (apply to category only)
            if cat == "Business & Economy":
                text_to_check = ((n.title or "") + " " + (n.raw_news.description or "")).lower()
                business_keywords = [
                    "market", "stock", "economy", "finance", "trade", "bank", "ipo", "startup", 
                    "business", "inflation", "tax", "revenue", "profit", "investment", "shares", 
                    "sensex", "nifty", "gdp", "corporate", "merger", "acquisition", "deal", "funding"
                ]
                if not any(k in text_to_check for k in business_keywords):
                    # If it doesn't look like business, check if it fits Technology or move to General
                    if re.search(r"\b(?:tech|technology|ai)\b", text_to_check):
                        cat = "Technology"
                    else:
                        # If it's not business or tech, don't add to a specific category, but still add to country
                        cat = None # Mark as not fitting a specific category for now

            # Add to category with balancing (Global limit per category to avoid saturation)
            if not cat or cat in ["General", "Other News", "Breaking News"]:
                # --- CATEGORY RECOVERY LOGIC ---
                text_pool = ((n.title or "") + " " + (n.why_it_matters or "")).lower()
                recovery_map = {
                    "Technology": ["technology", "tech", "ai", "artificial intelligence", "software", "chip", "semiconductor", "digital", "startup", "robot", "cyber", "iphone", "samsung", "nvidia"],
                    "Business & Economy": ["market", "stock", "inflation", "gdp", "trade", "bank", "finance", "ceo", "company", "merger", "startup", "revenue", "profit", "loss", "fiscal", "budget", "shares", "invest", "economy"],
                    "Politics": ["government", "policy", "election", "biden", "trump", "modi", "minister", "senate", "law", "parliament", "treaty", "diplomatic", "vote", "congress", "white house"],
                    "Science & Health": ["cancer", "health", "medical", "space", "study", "research", "doctor", "virus", "nasa", "pills", "vaccine", "biology", "scientific", "astronomy", "climate"],
                    "Sports": ["cricket", "football", "match", "fifa", "ipl", "tournament", "score", "player", "olympics", "goal", "wicket", "stadium", "tennis", "basketball", "league"],
                    "Education": ["student", "university", "college", "school", "scholarship", "exam", "education", "learning", "internship", "admission", "course", "campus", "recruitment", "result", "jee", "neet", "upsc", "gate", "fellowship", "stipend"],
                    "Defense & Security": ["defense", "military", "army", "navy", "missile", "security", "weapon", "war", "border", "pentagon", "nato"],
                    "Entertainment": ["movie", "film", "star", "celebrity", "actor", "music", "award", "oscar", "hollywood", "bollywood", "singer", "album", "streaming", "netflix"],
                    "Lifestyle & Wellness": ["travel", "wellness", "lifestyle", "fashion", "food", "health tips", "fitness", "beauty", "recipe", "vacation"]
                }
                
                for r_cat, keywords in recovery_map.items():
                    if any(re.search(r"\b" + re.escape(kw) + r"s?\b", text_pool) for kw in keywords):
                        cat = r_cat
                        break

            # --- STUDENT PORTAL CATEGORIZATION ---
            # If Education, we sub-categorize for the portal
            if cat == "Education":
                text_pool = ((n.title or "") + " " + (n.why_it_matters or "")).lower()
                student_cat = "All Updates"
                if any(kw in text_pool for kw in ["scholarship", "internship", "fellowship", "stipend", "grant", "financial aid", "funding"]):
                    student_cat = "Scholarships & Internships"
                elif any(kw in text_pool for kw in ["exam", "result", "score", "admit card", "board", "jee", "neet", "upsc", "gate", "cgl", "cutoff", "hall ticket"]):
                    student_cat = "Exams & Results"
                elif any(kw in text_pool for kw in ["admission", "apply now", "enroll", "university notice", "college notice", "course", "degree", "bachelors", "masters", "phd", "counseling"]):
                    student_cat = "Admissions & Courses"
                elif any(kw in text_pool for kw in ["career", "job", "hiring", "layoff", "placement", "salary", "recruitment", "vacancy", "walk-in", "startup", "internship"]):
                    student_cat = "Career & Jobs"
                
                item_data["student_category"] = student_cat
            
            if cat and cat in categories:
                # DIVERSITY FILTER: Ensure at least 15-20 per category if available
                limit = 25 if cat in ["Sports", "Entertainment"] else 30 
                if len(categories[cat]) < limit:
                    categories[cat].append(item_data)
            
            # Add to Global bucket if no country
            if not n.country:
                countries["Global"].append(item_data)

        # Use verified identities for comments, shares, saves and tracking.
        trending_list = [
            {"id": n.id, "title": n.title, "bullets": n.summary_bullets or [],
             "source_name": n.source_name, "url": n.url, "image_url": n.image_url,
             "country": n.country, "category": n.category,
             "published_at": n.published_at.isoformat() if n.published_at else None}
            for n in sorted_news if n not in top_10_pool[:50] and n.title
        ][:15]

        # 3. Twitter Intelligence
        twitter_news = session.query(VerifiedNews).filter(VerifiedNews.category == "Twitter 𝕏").order_by(VerifiedNews.created_at.desc()).limit(30).all()

        # Use the current business stories and their published analysis.
        from src.config.intel import intel_category
        premium_intel = [{
            "id": news.id,
            "title": news.title,
            "headline": news.title,
            "summary": news.why_it_matters or (news.summary_bullets or [""])[0],
            "prediction": news.short_term_impact,
            "published_at": news.published_at.isoformat() if news.published_at else None,
            "url": news.raw_news.url if news.raw_news else "#",
            "image_url": news.image_url,
            "source_name": news.raw_news.source_name if news.raw_news else "Source",
        } for news in [n for n in sorted_news if intel_category(n.category)][:15]]

        digest_data = {
            "date": datetime.utcnow().strftime("%Y-%m-%d"),
            "breaking_news": breaking_news_items,  # NEW: Top 20 breaking news
            "premium_intel": premium_intel,
            "top_stories": [
                {
                    "id": n.id,
                    "title": n.title,
                    "url": n.raw_news.url if n.raw_news else "#",
                    "source_name": n.raw_news.source_name if n.raw_news else "Source",
                    "image_url": n.image_url,
                    "bullets": n.summary_bullets or [n.title],
                    "why": n.why_it_matters or "",
                    "affected": n.who_is_affected or "",
                    "short_impact": n.short_term_impact or "",
                    "long_impact": n.long_term_impact or "",
                    "tags": n.impact_tags or ["Intelligence"],
                    "bias": n.bias_rating or "",
                    "category": n.category,
                    "country": n.country or "Global",
                    "lang": n.lang or "english",
                    "published_at": n.published_at.isoformat() if n.published_at else None,
                    "analysis": n.analysis # INCLUDE FULL ANALYSIS FOR HEALING LOGIC
                } for n in top_10_pool[:50]
            ],
            "twitter_intelligence": [
                {
                    "id": n.id,
                    "author": (n.raw_news.author if n.raw_news and n.raw_news.author else "X User").replace("@", ""),
                    "text": n.title,
                    "url": n.raw_news.url if n.raw_news else "https://twitter.com",
                    "image": n.image_url,
                    "engagement": "High Momentum"
                } for n in twitter_news
            ],
            "trending_news": trending_list[:15],  # Increased to 15
            "brief": [], # Will populate below
            "categories": categories,
            "countries": countries,
            "insight": "Intelligence analysis complete. Major shifts detected in tech and policy sectors.",
            "generated_at": datetime.utcnow().isoformat()
        }

        # The mobile brief displays twelve verified headlines.
        digest_data["brief"] = [
            {"id": n.id, "title": n.title, "country": n.country}
            for n in top_10_pool[:12] if n.title
        ]

        from src.config.countries import country_coverage, english_home_rows
        coverage = digest_data["coverage"] = country_coverage(english_home_rows(digest_data))
        logger.log(logging.INFO if coverage["target_met"] else logging.WARNING,
                   "Published Home coverage %s", coverage)
        # Retain the two most recent source digests per day. A language first seen
        # during a refresh can use the previous cycle even after a new one publishes.
        transaction_lock(session, "digest-publication")
        now = datetime.utcnow()
        today_start = now.replace(hour=0, minute=0, second=0, microsecond=0)
        recent_digests = session.query(DailyDigest).filter(
            DailyDigest.is_published.is_(True), DailyDigest.date >= today_start,
        ).order_by(DailyDigest.date.desc()).limit(2).all()
        if len(recent_digests) == 2:
            entry = recent_digests[-1]
            entry.date = now
            entry.content_json = digest_data
        else:
            session.add(DailyDigest(date=now, content_json=digest_data, is_published=True))

        session.commit()
        logger.info(f"Digest complete: {len(digest_data.get('top_stories', []))} stories, {len(digest_data.get('breaking_news', []))} breaking.")
        
        return digest_data

