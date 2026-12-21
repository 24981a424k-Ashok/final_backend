"""Run with python -B check_reader_workflows.py from the backend root. Mock delivery services only."""
if __name__ != "__main__":
    raise ImportError("Run this isolated check as a standalone script")

import sys,os,tempfile,logging,asyncio
from unittest.mock import patch
patch("dotenv.load_dotenv", return_value=False).start()
logging.disable(logging.CRITICAL)
os.environ.update(PYTHON_DOTENV_DISABLED="1",DATA_DIR_PATH=tempfile.mkdtemp(),DATABASE_URL="sqlite:///check.db",REDIS_URL="")

from pathlib import Path
from datetime import datetime, timedelta, timezone
sys.path.insert(0,str(Path.cwd()))
os.environ["DATABASE_URL"]="sqlite:///"+(Path(os.environ["DATA_DIR_PATH"])/"checks.db").as_posix()
os.environ["ADMIN_JWT_SECRET"]=os.urandom(32).hex()
from src.database.models import *
from src.delivery import web_dashboard as w, reader_auth as auth, user_retention as r
from fastapi import FastAPI
from fastapi.testclient import TestClient
import json
app=FastAPI()
for router in [w.router,r.router,r.router_api,r.router_legacy]:app.include_router(router)
assert engine.dialect.name=="sqlite" and Path(engine.url.database).parent.resolve()==Path(os.environ["DATA_DIR_PATH"]).resolve()
Base.metadata.create_all(engine)
def verify(token):
 return dict(uid="demo",email="demo@example.invalid",email_verified=token=="verified",firebase={"sign_in_provider":"password"})
auth.verify_token=w.verify_token=verify
c=TestClient(app)
with SessionLocal() as db:
 db.add(VerifiedNews(id=1,title="Public library opens",summary_bullets=["Books available"],category="technology",published_at=datetime.now(timezone.utc).replace(tzinfo=None),impact_score=8,raw_news=RawNews(url="https://example.invalid/a",source_name="Demo")))
 db.commit()
prefix='/api/v2/retention/'
count=0
def check(method,path,data=None,status=200):
 global count
 res=c.request(method,path if path.startswith('/') else prefix+path,json=data)
 assert res.status_code==status,(path,res.status_code,res.text[:150])
 count+=1
 return res.json()
check("GET","status",status=401)
check("POST","/api/login",dict(id_token="unverified"),403)
check("POST","/api/login",dict(id_token="verified"))
c.headers["authorization"]="Bearer verified"
check("GET","status")
check("POST","ping_streak",{})
check("POST","folders",dict(name="Library"))
check("POST","save",dict(news_id=1))
assert check("POST","save",dict(news_id=1))["status"]=="already_saved"
check("POST","save",dict(news_id=44),404)
check("POST","history",dict(news_id=1))
check("GET","saved/demo")
check("GET","history/demo")
check("GET","saved/other",status=403)
check("POST","/api/save-note",dict(text="Library",url="https://example.invalid/a"))
check("POST","/api/user/language",dict(language="telugu"))
check("PUT","notification-preferences",dict(smsEnabled=True),422)
check("PUT","notification-preferences",dict(globalEnabled=False))
assert not check("GET","notification-preferences")["preferences"]["globalEnabled"]
grant=check("POST","register_push_token",dict(push_token="fake-demo"))["revocation"]
check("POST","revoke-push-registration",dict(revocation=grant))
with SessionLocal() as db:assert db.query(PushRegistration).count()==0
check("DELETE","saved/demo")
check("DELETE","history/demo")
print(count,"reader checks passed",flush=True)
class Translator:
 async def translate_stories(self,stories,lang):
  return [dict(s,title="localized "+s["title"],is_translated=True) for s in stories]
now_utc = datetime.now(timezone.utc).replace(tzinfo=None)
def publish(i):
 date=now_utc-timedelta(minutes=15*(3-i))
 with SessionLocal() as db:
  db.add(DailyDigest(date=date,is_published=True,content_json={"top_stories":[{"id":1,"title":"Story "+str(i),"url":"https://example.invalid/a","bullets":["New books"]}]}))
  db.commit()
 return date.isoformat()
first=publish(1)
assert asyncio.run(w.refresh_localized_bootstrap(None,None,"telugu",first,Translator()))
path="/api/v2/bootstrap?lang=telugu"
assert check('GET',path)['cycle_id']==first
second=publish(2)
async def unavailable(*args,**kwargs):return False
w._refresh_requested_feed=unavailable
pending=check("GET",path)
assert pending["cycle_id"]==first and pending["refresh_in_progress"]
assert asyncio.run(w.refresh_localized_bootstrap(None,None,"telugu",second,Translator()))
assert check("GET",path)["cycle_id"]==second
assert check("GET",path)["cycle_id"]==second
print("previous cycle, new cycle and repeat read passed")
from src.delivery import feed_features as features
from src.config.countries import COUNTRY_REGISTRY
with SessionLocal() as db:
 for i,code in enumerate(COUNTRY_REGISTRY):
  db.add(VerifiedNews(id=10+i,title=f'City library announces science program {i}',summary_bullets=['The program starts on Monday.'],country=code,category="Technology",impact_score=7,created_at=now_utc-timedelta(hours=1),published_at=now_utc-timedelta(hours=1),raw_news=RawNews(url=f'https://example.invalid/{i}',url_to_image="https://example.invalid/a.jpg")))
 db.commit()
print("more",len(check('GET','/api/more-stories/top_stories/1')['stories']))
print("personal",len(check('GET','/api/v2/get-personal-news?q=library')['articles']))
token=check("POST","/api/v2/share",dict(article_id="10"))['id']
for ref in (token,"10","10"):
 data=check("GET","/api/article/"+ref)
 assert data["article"]["id"]==data["id"]==10
 assert data["article"]["title"]==data["title"]=="City library announces science program 0"
check("GET","/api/article/800000",status=404)
check("GET","/api/article/garbage",status=404)
print("legacy and new detail and snapshot formats passed")
with SessionLocal() as db:
 row=db.query(ArticleShare).first()
 row.expires_at=datetime.now(timezone.utc).replace(tzinfo=None)-timedelta(seconds=1);db.commit()
check("GET","/api/article/"+token,status=410)
print('share and expiry ok')
check("POST","track_topic",dict(article_id="10"))
with SessionLocal() as db:
 t=db.query(TopicTracking).first()
 assert t.news_id==10 and (t.expires_at-t.created_at).days>=29
 print("track",t.topic_keywords)


from src.delivery.publisher_stories import remember_publisher_stories
from src.utils.translator import NewsTranslator
from unittest.mock import AsyncMock
from src.config.countries import COUNTRY_REGISTRY
from src.utils.translator import LANGUAGE_CODES
assert all(entry[1] in LANGUAGE_CODES.values() for entry in COUNTRY_REGISTRY.values())
print("All country languages supported")
provider = NewsTranslator()
provider._record_provider_error("fixture", Exception("insufficient_quota"))
assert not provider._candidate_keys(["fixture"])
assert provider._candidate_keys(["other"]) == ["other"]
external_url = "https://example.invalid/research"
remember_publisher_stories([dict(title="Tokyo science scholarships for students", url=external_url, image_url=external_url+".jpg",summary="Students can apply this week.")])
check("POST","/api/v2/share",dict(article_id="https://example.invalid/made-up"),404)
ext_id = check("POST","/api/v2/share",dict(article_id=external_url))["id"]
ext = check("GET","/api/article/"+ext_id)["article"]
assert ext["title"].startswith("Tokyo science") and ext["image_url"].endswith(".jpg")
check("POST","track_topic",dict(article_id=external_url))
check("POST","track_topic",dict(article_id=external_url))
with SessionLocal() as db:
 assert db.query(TopicTracking).filter(TopicTracking.news_id.is_(None)).count()==1
 date=now_utc
 db.add(DailyDigest(date=date,is_published=True,content_json={"premium_intel":[{"id":10,"title":"Library report","summary":"A library opened."}]}))
 db.commit()
assert check("GET","/api/v2/cycle")["cycle_id"]==date.isoformat()
assert check("GET","/api/v2/intel")["articles"][0]["title"]=="Library report"
w.universe_collector._fetch_regional_newspapers=AsyncMock(return_value=[])
w.translator=Translator()
assert check("GET","/api/v2/intel?lang=telugu")["articles"][0]["is_translated"]
j=check("POST","/api/v2/universe/news?lang=auto",{"country":"Japan"})
assert j["language"]=="japanese" and j["news"]["top_stories"][0]["is_translated"]
assert check("GET","/api/v2/universe/news?lang=telugu&country=Japan")["language"]=="telugu"
print("Publisher link, tracking, Intel, country language, manual override and quota cooldown passed")

from src.collectors.feed_images import feed_image
assert feed_image({"link":"https://example.invalid/story","media_thumbnail":[],"summary":"<img width='1' src='pixel.png'><img data-src='/story.jpg'>"})=="https://example.invalid/story.jpg"
assert feed_image({"media_content":[{"type":"video/mp4","url":"https://example.invalid/video.mp4"}]}) is None
assert feed_image({"content":[{"value":'<img srcset="https://example.invalid/first.jpg 1x, https://example.invalid/second.jpg 2x">'}]}).endswith("second.jpg")
from src.collectors.rss_collector import RSSCollector
stamp = RSSCollector()._parse_date({"published":"2026-12-17T15:30:00+05:30"})
assert stamp == datetime(2026,12,17,10)
print("Feed image and UTC timestamp checks passed")

from unittest.mock import patch
from types import SimpleNamespace
from src.delivery.notifications import NotificationManager
with patch("src.config.firebase_config.initialize_firebase"), patch("src.delivery.notifications.messaging.send_each_for_multicast") as mock_send:
 mock_send.return_value=SimpleNamespace(success_count=1,responses=[SimpleNamespace(success=True),SimpleNamespace(success=False)])
 assert NotificationManager.send_push_notification(["one","two"],"test","test")=={"one"}
 print("partial push failure isolated")
from unittest.mock import Mock,AsyncMock
from src.scheduler.task_scheduler import check_topic_tracking
from src.delivery.notifications import NotificationManager
from src.services.resend_email import ResendEmailManager
NotificationManager.send_sms=AsyncMock(return_value=False)
ResendEmailManager.send_email=Mock(return_value=False)
push=NotificationManager.send_push_notification=Mock(side_effect=[set(),{'test-only'}])
with SessionLocal() as db:
 u=db.query(User).first()
 u.notification_preferences={"globalEnabled":True,"frequency":"immediate"}
 u.push_token="test-only"
 u.email=None
 db.add(VerifiedNews(id=999,title="City library science program continues",category="Technology",created_at=datetime.now(timezone.utc).replace(tzinfo=None)+timedelta(seconds=2),raw_news=RawNews(url="https://example.invalid/new")))
 db.commit()
 for attempt in range(3):
  asyncio.run(check_topic_tracking(db))
  print("calls",push.call_count,db.query(TrackNotification).count())
 assert push.call_count==2 and push.call_args.kwargs["data"]["articleId"]=="999"
 assert db.query(TrackNotification).count()==1
print("Push retry, deduplication and article id passed")

from src.delivery.notifications import push_allowed
from types import SimpleNamespace
from unittest.mock import patch
with SessionLocal() as db:
 u=db.query(User).first()
 u.notification_preferences={"deadlinesEnabled":False}
 assert not push_allowed(db,u,None,"deadline")
 u.notification_preferences={"deadlinesEnabled":True}
 assert push_allowed(db,u,None,"deadline")
 print("deadline flag passed")

c.headers.pop('authorization',None)
from unittest.mock import AsyncMock
from types import SimpleNamespace
w.settings.OTP_HASH_SECRET=os.urandom(32).hex()
w.create_custom_token=lambda uid:"test-only"
base="/api/auth/twilio/"
phone="+12025550123"
def send(p):return c.post(base+"send-otp",json={"phone":p})
def check(p,code):return c.post(base+"verify-otp",json={"phone":p,"otp":code})
w.twilio_helper.send_otp=AsyncMock(return_value=False)
other="+12025550124"
assert send(other).status_code==503
assert check(other,w.twilio_helper.send_otp.await_args.args[1]).status_code==400
w.twilio_helper.send_otp=AsyncMock(return_value=True)
resp=send(phone)
assert resp.json()=={"status":"success","message":"OTP sent","delivery":"sms"},resp.status_code
code=w.twilio_helper.send_otp.await_args.args[1]
assert send(phone).status_code==429
assert check(other,code).status_code==400
assert check(phone,str((int(code)+1)%1000000).zfill(6)).status_code==400
assert check(phone,code).json()["custom_token"]=="test-only"
assert check(phone,code).status_code==400
print("OTP rejection, expiry after send failure, success, rates, wrong phone, wrong code, reuse passed")
def google(token):
 if token!="fixture-good":return None
 return dict(uid="google-demo",email="google@example.invalid",email_verified=True,firebase={"sign_in_provider":"google.com"})
auth.verify_token=w.verify_token=google
for token in ("fixture-good","fixture-bad"):
 res=c.post("/api/login",json={"idToken":token,"id_token":token,"token":token})
 print("Google fixture",token,res.status_code,res.json().get("status"))

 assert res.status_code==(200 if token=="fixture-good" else 401)
print("Local backend checks passed")

from src.config.countries import COUNTRY_REGISTRY, country_coverage, normalize_country
for code in COUNTRY_REGISTRY:
 assert normalize_country(code)[3]==code,code
rows=[dict(country=code,title="Report "+code) for code in COUNTRY_REGISTRY]
assert not country_coverage(rows[:40]+rows[:5])["target_met"]
assert country_coverage(rows[:41])["target_met"]
assert not country_coverage(rows)["missing"]
from src.utils.student_filter import student_section
for title,section in [
 ("Engineering scholarships for university students","Scholarships & Internships"),
 ("Board exam results announced","Exams & Results"),
 ("Medical admissions open","Admissions & Courses"),
 ("Campus placements for freshers","Career & Jobs"),
 ("New education policy for schools","Education & Policy"),
 ("College football results",None),("University researchers discover a star",None),
 ("Medical exam after a crash",None),("Company sales rise",None)]:
 assert student_section(title,"School scholarship background")==section,title
from src.utils.translator import NewsTranslator
validator=NewsTranslator()
sample="\u0c35\u0c3f\u0c26\u0c4d\u0c2f\u0c3e\u0c30\u0c4d\u0c25\u0c41\u0c32\u0c41 "
assert validator.valid_translation("Students 15%",sample+"\u0c67\u0c6b%","telugu")
for value in ["16%","15","-15%","15% \u4e2d"]:
 assert not validator.valid_translation("Students 15%",sample+value,"telugu")
from src.collectors.feed_images import enrich_publisher_images
from unittest.mock import MagicMock
mock=MagicMock()
mock.__enter__.return_value=mock
mock.status_code=200
mock.headers={"Content-Type":"text/html"}
mock.iter_content.return_value=[b'<meta property="og:image" content="/news.jpg">']
cards=[{"url":link} for link in ("https://techcrunch.com/story","https://techcrunch.com@other.invalid/news","https://other.invalid/")]
with patch("requests.get",return_value=mock) as get:
 enrich_publisher_images(cards,"image_url")
 assert cards[0]["image_url"]=="https://techcrunch.com/news.jpg" and get.call_count==1 and not get.call_args.kwargs["allow_redirects"]
print("Coverage thresholds, student categories, numeric translation and publisher cards passed")

from src.utils.translator import _story_text
from types import SimpleNamespace
assert not validator.valid_translation("Students 15%", sample+"15% \u4e2d", "Telugu")
story=dict(id=1,title="Students 15%",bullets=["Students 20%"])
title_key=next(k for k in _story_text(story) if k!="b")
provider_requests=[]
async def fake_response(**kw):
 payload=json.loads(kw["messages"][1]["content"])["0"]
 provider_requests.append(payload)
 fields=({title_key:sample+"15%","b":[sample+"99%"]} if len(provider_requests)==1 else {"b":[sample+"20%"]})
 return SimpleNamespace(choices=[SimpleNamespace(message=SimpleNamespace(content=json.dumps({"0":fields})))])
client=MagicMock()
client.chat.completions.create=fake_response
validator.groq_keys=["mock1","mock2"]
validator.openai_keys=[]
validator._candidate_keys=lambda keys:keys
validator._get_client_by_key=lambda key:(client,"Groq")
async def no_fallback(*args):
 raise AssertionError("unnecessary fallback")
validator.translate_text=no_fallback
for cached in (False,True):
 result=asyncio.run(validator.translate_stories([story,story],"telugu"))
 assert len(result)==2 and all(item["is_cached"]==cached and item["is_translated"] and item["bullets"]==[sample+"20%"] for item in result),result
assert provider_requests==[_story_text(story),{"b":["Students 20%"]}],provider_requests
print("Translation retry of damaged fields only, deduplication and database reuse passed")
