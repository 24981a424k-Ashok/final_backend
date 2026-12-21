"""Bounded fallback for the Global student page when the local edition is empty."""
import asyncio
import calendar
from datetime import datetime, timezone
from html import unescape
import re
import time
from urllib.parse import urlsplit

import feedparser
import httpx

from src.collectors.feed_images import feed_image
from src.utils.student_filter import student_section


EDUCATION_FEEDS = (
    ("The Guardian", "https://www.theguardian.com/education/rss"),
    ("Indian Express", "https://indianexpress.com/section/education/feed/"),
    ("Higher Ed Dive", "https://www.highereddive.com/feeds/news/"),
    ("BBC", "https://feeds.bbci.co.uk/news/education/rss.xml"),
)


def clean(value):
    return " ".join(re.sub(r"<[^>]+>", " ", unescape(value or "")).split())


def parse_education_feed(content, publisher):
    rows = []
    for entry in feedparser.parse(content).entries[:40]:
        title, url = clean(entry.get("title")), entry.get("link") or ""
        date = entry.get("published_parsed") or entry.get("updated_parsed")
        if not date or not title or not url.startswith(("https://", "http://")):
            continue
        stamp = calendar.timegm(date)
        if not 0 <= time.time() - stamp <= 14 * 86400:
            continue
        summary = clean(entry.get("summary"))[:500]
        section = student_section(title, summary)
        if not section or not urlsplit(url).hostname:
            continue
        rows.append(dict(id=0, title=title, summary=summary, category=section,
                         url=url, country="Global", source_name=publisher,
                         published_at=datetime.fromtimestamp(stamp, timezone.utc).isoformat(),
                         image_url=feed_image(entry), trend_score=80, tags=[]))
    return rows


async def education_articles():
    async with httpx.AsyncClient(timeout=3, follow_redirects=True, max_redirects=2) as client:
        async def fetch(publisher, url):
            async with client.stream("GET", url) as response:
                response.raise_for_status()
                content = bytearray()
                async for chunk in response.aiter_bytes():
                    if len(content) + len(chunk) > 2000000:
                        return []
                    content.extend(chunk)
            return await asyncio.to_thread(parse_education_feed, bytes(content), publisher)

        groups = await asyncio.gather(*(asyncio.wait_for(fetch(*source), 5)
                                        for source in EDUCATION_FEEDS), return_exceptions=True)
    return [row for group in groups if isinstance(group, list) for row in group]
