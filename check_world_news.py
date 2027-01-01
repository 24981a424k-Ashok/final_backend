from unittest.mock import patch, Mock
from src.collectors import world_news as w
import os


def main():
    row = dict(url="https://example.org/story", title="Schools", source_country="FR",
               publish_date="2026-12-29 12:30:00", text="Sample")
    client = Mock()
    client.set.side_effect = [True, False, True]
    response = Mock(status_code=200)
    response.json.return_value = dict(news=[row, {}, dict(row, url="file:///test")])
    with patch.dict(os.environ, WORLDNEWS_API_KEY="fixture"), patch.object(w.redis_cache, "redis_client", client), \
            patch.object(w.requests, "get", return_value=response) as get, patch.object(w, "record"), \
            patch.object(w.NewsCollector, "_save_articles", return_value=1) as save:
        assert w.collect() == (1, "completed")
        assert w.collect() == (0, "cooldown")
        assert get.call_count == 1
        articles, = save.call_args.args
        assert len(articles) == 1 and articles[0]["target_country"] == "fr"
        assert articles[0]["publishedAt"] == "2026-12-29T12:30:00Z"
        response.status_code = 429
        assert w.collect() == (0, "limited")
        client.expire.assert_called_once_with("worldnews:hourly:v1", 86400)
    print("World News mapping and quota checks passed")


if __name__ == "__main__":
    main()
