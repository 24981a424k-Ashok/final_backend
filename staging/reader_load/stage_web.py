import os,uvicorn,jwt
from src.database.models import engine,SessionLocal,User
from sqlalchemy import text
assert engine.url.host=='postgres' and os.environ['REDIS_URL']=='redis://redis:6379/0'
if os.getenv('UNIARC_ISOLATED_TEST') != '1':
    raise RuntimeError('Only for the private Docker test project')
from main import app
from src.delivery import reader_auth
def local_session(token):
    try:return jwt.decode(token,os.environ["TEST_SECRET"],algorithms=["HS256"],audience="isolated-stage")
    except jwt.InvalidTokenError:return None
reader_auth.verify_token=local_session
