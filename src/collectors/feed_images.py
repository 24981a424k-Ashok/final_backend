"""Read only image links supplied by the publisher. Never request arbitrary pages."""
from html import unescape
from html.parser import HTMLParser
from urllib.parse import urljoin, urlsplit


class _Images(HTMLParser):
    def __init__(self):
        super().__init__()
        self.urls = []
        self.cards = []

    def handle_starttag(self, tag, attrs):
        data = dict(attrs)
        if tag in ("img", "source"):
            if data.get("width") in ("0", "1") or data.get("height") in ("0", "1"):
                return
            variants = (data.get("srcset") or "").split(",")
            self.urls.extend([data.get("data-src"), data.get("data-original")])
            self.urls.extend(v.split()[0] for v in reversed(variants) if v.strip())
            self.urls.append(data.get("src"))
        if tag == "meta" and (data.get("property") or data.get("name")) in ("og:image", "og:image:secure_url", "og:image:url", "twitter:image", "twitter:image:src"):
            self.cards.append(data.get("content"))
            self.urls.append(data.get("content"))


def article_image(data):
    """Normalize stored publisher metadata without requesting remote URLs."""
    for key in ("image_url", "image", "urlToImage", "url_to_image", "thumbnail", "og_image"):
        value = data.get(key)
        if isinstance(value, dict):
            value = value.get("url") or value.get("href") or value.get("src")
        if not isinstance(value, str):
            continue
        value = unescape(value.strip())
        if value.startswith("//"):
            value = "https:" + value
        if value.startswith("/static/"):
            return value
        try:
            parts = urlsplit(value)
            if (parts.scheme in ("http", "https") and parts.hostname and not parts.username
                    and parts.hostname.rstrip(".") != "picsum.photos" and not parts.hostname.rstrip(".").endswith(".picsum.photos")):
                return value
            if not parts.scheme and not parts.netloc and ".." not in parts.path.split("/") and parts.path.lower().endswith((".jpg", ".jpeg", ".png", ".webp", ".gif", ".avif")):
                return value if value.startswith("/") else "/static/" + value
        except ValueError:
            continue
    return None


def feed_image(entry):
    def clean(raw):
        if not raw or not isinstance(raw, str):
            return None
        try:
            if raw.strip().lower() in ("", "none", "null", "undefined", "false") or raw.strip().startswith("#"):
                return None
            url = urljoin(entry.get("link") or "", unescape(raw.strip()))
            parts = urlsplit(url)
            if parts.scheme in ("https", "http") and article_image({"image": url}):
                return url
        except ValueError:
            pass
        return None

    for tag in ("image", "thumbnail", "og_image", "image_url", "urlToImage", "url_to_image"):
        raw = entry.get(tag)
        if isinstance(raw, dict):
            raw = raw.get("href") or raw.get("url") or raw.get("src")
        if raw and clean(raw):
            return clean(raw)
    for group in ("media_content", "media_thumbnail", "links", "enclosures"):
        for media in entry.get(group) or []:
            if not isinstance(media, dict):
                continue
            mime = (media.get("type") or "").lower()
            if group in ("links", "enclosures") and not mime.startswith("image/") and not (
                media.get("rel") == "enclosure" and not mime and
                str(media.get("href") or media.get("url") or "").lower().split("?")[0].endswith((".jpg", ".png", ".webp", ".jpeg"))
            ):
                continue
            if media.get("medium") in ("video", "audio") or mime.startswith(("video/", "audio/")):
                continue
            url = clean(media.get("url") or media.get("href"))
            if url:
                return url
    body_content = entry.get("content") or []
    content = [body_content] if isinstance(body_content, str) else [
        item.get("value") for item in body_content if isinstance(item, dict)
    ]
    for body in [*content, entry.get("summary"), entry.get("description")]:
        if isinstance(body, str) and "<" in body:
            parser = _Images()
            try:
                parser.feed(body[:250000])
            except (ValueError, AssertionError):
                continue
            for raw in parser.urls:
                url = clean(raw)
                if url:
                    return url
    return None


_PUBLISHERS = frozenset(("techcrunch.com", "www.wired.com", "www.theguardian.com",
                         "www.technologyreview.com", "venturebeat.com", "blog.google",
                         "www.thehindu.com", "www.bbc.com", "www.bbc.co.uk",
                         "arstechnica.com", "openai.com", "deepmind.google", "www.anthropic.com",
                         "ai.meta.com", "blogs.microsoft.com", "huggingface.co",
                         "www.japantimes.co.jp", "www.cbc.ca", "www.channelnewsasia.com",
                         "www.nytimes.com", "www.lemonde.fr", "www.dawn.com",
                         "www.philstar.com", "dailynewshungary.com", "mexiconewsdaily.com",
                         "www.rnz.co.nz", "www.ansa.it", "www.standardmedia.co.ke"))


def _trusted_page(url):
    try:
        return urlsplit(url).netloc.lower() in _PUBLISHERS and url.startswith("https://")
    except (ValueError, AttributeError):
        return False


def _card_image(url):
    import requests
    if not _trusted_page(url):
        return None
    try:
        with requests.get(url, stream=True, timeout=(1, 2), allow_redirects=False) as response:
            if response.status_code != 200 or "text/html" not in response.headers.get("Content-Type", "").lower():
                return None
            parser = _Images()
            for index, chunk in enumerate(response.iter_content(16384)):
                parser.feed(chunk.decode("utf8", "ignore"))
                for value in parser.cards:
                    image = feed_image({"link": url, "image": value})
                    if image and image.startswith("https://") and image != url:
                        return image
                if index >= 11 or b"</head>" in chunk.lower():
                    break
    except (requests.RequestException, ValueError, AssertionError):
        pass
    return None


def merge_feed_images(rows, field):
    """Keep the first story and recover image metadata only for the identical URL."""
    unique = {}
    for row in rows:
        url = row.get("url")
        if not url:
            continue
        story = unique.setdefault(url, row)
        if not article_image({field: story.get(field)}):
            story[field] = article_image(row)
    return list(unique.values())


def enrich_publisher_images(rows, field, limit=8):
    from concurrent.futures import ThreadPoolExecutor
    missing = {}
    for row in rows:
        url = row.get("url")
        if not article_image({field: row.get(field)}):
            row[field] = None
            supplied = feed_image({**row, "link": url})
            if supplied:
                row[field] = supplied
        if not row.get(field) and _trusted_page(url):
            missing.setdefault(url, []).append(row)
    if not missing:
        return
    # Use the limited page fetches across hosts before trying a second page.
    counts = {}
    def host_order(url):
        host = urlsplit(url).hostname
        counts[host] = counts.get(host, 0) + 1
        return counts[host]
    urls = sorted(missing, key=host_order)[:limit]
    with ThreadPoolExecutor(max_workers=4) as pool:
        for url, image in zip(urls, pool.map(_card_image, urls)):
            if image:
                for row in missing[url]:
                    row[field] = image
