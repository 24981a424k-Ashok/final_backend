import os,logging,threading,asyncio,time,sys
from datetime import datetime
from http.server import ThreadingHTTPServer,BaseHTTPRequestHandler
from email.utils import formatdate
from unittest.mock import AsyncMock
from src.database.models import SessionLocal,RawNews,VerifiedNews,engine,DailyDigest
from src.collectors.rss_collector import RSSCollector
from src.config.countries import COUNTRY_REGISTRY
from src.digest.generator import DigestGenerator
from src.analysis.breaking_news_analyzer import BreakingNewsAnalyzer
from src.utils.redis_cache import redis_cache
assert engine.url.host=="postgres" and redis_cache.redis_client.ping()
logging.disable(logging.WARNING)
BreakingNewsAnalyzer.analyze_breaking_batch=AsyncMock(return_value=[])
if os.getenv('UNIARC_ISOLATED_TEST') != '1':
    raise RuntimeError('Only for the private Docker test project')
class Handler(BaseHTTPRequestHandler):
    def log_message(self,*a):pass
    def do_GET(self):
        code=self.path.split('/')[-1]
        body='<rss version="2.0"><channel><title>Fixture '+code+'</title>'
        for i in range(3):
            tag=self.path+'/'+str(i)
            title=['University scholarships for students announced in','New technology research grant expands engineering opportunities in','New science and health investment announced in'][i]+' '+COUNTRY_REGISTRY[code][0]+' report '+tag+' '+ ' '.join(f'section{n}{tag}' for n in range(5))
            body+=f'<item><title>{title}</title><link>https://sample.invalid{tag}</link><pubDate>{formatdate(usegmt=True)}</pubDate><description>University students can apply for the new international research scholarship this year.</description><enclosure url="https://images.example.org{tag}.jpg" type="image/jpeg" length="1000"/></item>'
        self.send_response(200)
        self.end_headers()
        self.wfile.write((body+'</channel></rss>').encode())
class Server(ThreadingHTTPServer):
    request_queue_size=128
server=Server(('127.0.0.1',0),Handler)
threading.Thread(target=server.serve_forever,daemon=True).start()

from src.scheduler import task_scheduler as jobs
from src.collectors import rss_collector
from src.collectors.gnews_collector import GNewsCollector
from src.collectors.yahoo_finance_collector import YahooFinanceCollector
from src.collectors.ai_tech_collector import AiTechCollector

class LocalFeeds(RSSCollector):
    def __init__(self):
        super().__init__()
        batch=str(time.time_ns())
        self.feeds={'edition-'+code:f'http://127.0.0.1:{server.server_port}/{batch}/{code}' for code in COUNTRY_REGISTRY}
        print('SCHEDULED RSS',batch,len(self.feeds),flush=True)

rss_collector.RSSCollector=LocalFeeds
jobs.NewsCollector.fetch_recent_news=lambda self:0
jobs.SocialMediaCollector.fetch_trending_india=lambda self:0
jobs.TwitterCollector.fetch_top_updates=lambda self:0
def skip_feed(self):
    self.last_fetch_status='completed'
    return 0
GNewsCollector.fetch_country_news=skip_feed
AiTechCollector.fetch_and_save=skip_feed
YahooFinanceCollector.fetch_recent_news=skip_feed
async def analysis(self,articles,**kwargs):
    return [dict(category='Technology',impact_score=8,summary_bullets=['Offline scholarship news for university students.']) for article in articles]
jobs.LLMAnalyzer.analyze_batch=analysis
jobs.pre_translate_top_stories=AsyncMock(return_value=True)
jobs.SmsNotifier.broadcast_breaking_news=AsyncMock()
from main import main
main()
