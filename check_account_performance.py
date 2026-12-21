"""Offline mobile retention regression. Run python -B check_account_performance.py."""
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from fastapi.testclient import TestClient
from sqlalchemy import event, inspect


def check(directory):
    from src.database.models import (engine, SessionLocal, User, VerifiedNews, RawNews,
                                     ReadHistory, SavedArticle, SystemConfig, init_db)
    assert engine.dialect.name == 'sqlite'
    assert Path(engine.url.database).resolve().parent == Path(directory).resolve()
    from main import app
    from src.delivery import reader_auth
    init_db()
    init_db()
    for table, expected in [('read_history', 'ix_history_user_date'),
                            ('saved_articles', 'ix_saved_user_story')]:
        assert expected in {idx['name'] for idx in inspect(engine).get_indexes(table)}
    with SessionLocal() as db:
        db.add_all([User(firebase_uid='reader-a'), User(firebase_uid='reader-b')])
        for i in range(1, 32):
            db.add(VerifiedNews(id=i, title=f'Headline {i}', category='Technology',
                                raw_news=RawNews(url=f'https://example.invalid/news/{i}',
                                                 source_name='Offline',
                                                 url_to_image=f'https://example.invalid/{i}.jpg')))
        db.commit()
        user = db.query(User).filter_by(firebase_uid='reader-a').one()
        for i in range(1, 31):
            db.add(SavedArticle(user_id=user.id, news_id=i))
            db.add(ReadHistory(user_id=user.id, news_id=i))
        db.commit()

    reads = []
    @event.listens_for(engine, 'before_cursor_execute')
    def trace(conn, cursor, statement, params, context, many):
        if statement.lstrip().upper().startswith('SELECT'):
            reads.append(statement)

    client = TestClient(app)
    def request(method, path, uid='reader-a', body=None, status=200):
        headers = {'Authorization': 'Bearer ' + uid} if uid else {}
        response = client.request(method, path, headers=headers, json=body)
        assert response.status_code == status, (path, response.status_code)
        if status == 200:
            assert 'private' in response.headers['cache-control']
            return response.json()

    saved = '/api/retention/saved-articles'
    history = '/api/user/read-history'
    try:
        with patch.object(reader_auth, 'verify_token', lambda token: {'uid': token}):
            request('GET', saved, None, status=401)
            for url in (saved, history):
                request('GET', url + '?uid=reader-b', status=403)
                reads.clear()
                data = request('GET', url + '?uid=reader-a')
                rows = data['articles'] if url == saved else data
                assert {r['id'] for r in rows} == set(range(1, 31))
                assert len(reads) <= 2, (url, len(reads))
                if url == saved:
                    assert all(r['image_url'].endswith(f"/{r['id']}.jpg") for r in rows)
            payload = dict(firebase_uid='reader-b', article_id='31', title='Headline 31')
            for path in ('/api/retention/save', '/api/retention/history'):
                request('POST', path, body=payload, status=403)
                for _ in range(2):
                    request('POST', path, 'reader-b', payload)
            assert [a['id'] for a in request('GET', saved, 'reader-b')['articles']] == [31]
            assert [a['id'] for a in request('GET', history, 'reader-b')] == [31]
            assert request('GET', '/api/v2/retention/status', 'reader-b')['history']
            with SessionLocal() as db:
                db.add(SystemConfig(config_key='maintenance_mode', config_value='true'))
                db.commit()
            request('GET', saved, status=503)
            with SessionLocal() as db:
                db.query(SystemConfig).filter_by(config_key='maintenance_mode').one().config_value = 'false'
                db.commit()
            assert len(request('GET', saved)['articles']) == 30
            print('PASS mobile aliases, bounded SELECTs, private accounts, repeat writes, migrations and maintenance')
    finally:
        client.close()
        engine.dispose()


if __name__ == '__main__':
    with TemporaryDirectory() as root, patch('dotenv.load_dotenv', return_value=False):
        os.environ.update(PYTHON_DOTENV_DISABLED='1', DATA_DIR_PATH=root,
                          DATABASE_URL='sqlite:///' + (Path(root) / 'reader.db').as_posix(),
                          REDIS_URL='', SENTRY_DSN='', ADMIN_JWT_SECRET=os.urandom(32).hex())
        from loguru import logger
        try:
            check(root)
        finally:
            logger.remove()
