"""Business and technology labels used by both the digest and reader API."""
def intel_category(value):
    return str(value or "").strip().casefold() in {
        "business & economy", "business", "economy", "finance", "markets", "technology",
        "tech", "ai & machine learning", "artificial intelligence", "business & finance",
        "business and economy", "science & technology", "science and technology",
    }
