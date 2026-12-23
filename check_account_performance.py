"""Offline mobile retention regression. Run python -B check_account_performance.py."""
import asyncio
import json
import os
from datetime import datetime, timedelta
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
            status_path = '/api/v2/retention/status'
            request('GET', status_path, None, status=401)
            request('GET', status_path + '?firebase_uid=reader-b', status=403)
            assert request('GET', status_path, 'reader-b')['history']
            assert request('GET', status_path, 'new-reader')['history'] == {}
            streak = '/api/retention/ping_streak'
            request('POST', streak, 'new-reader', {'firebase_uid': 'reader-b'}, status=403)
            for _ in range(2):
                ping = request('POST', streak, 'new-reader', {'firebase_uid': 'new-reader'})
                assert ping['current_streak'] == 1
                assert request('GET', status_path, 'new-reader')['current_streak'] == 1
            with SessionLocal() as db:
                a = db.query(User).filter_by(firebase_uid='reader-a').one()
                b = db.query(User).filter_by(firebase_uid='reader-b').one()
                a.current_streak = 7
                a.verified_login_phone = '+12025550101'
                a.notification_preferences = {'smsEnabled': True}
                db.query(ReadHistory).filter_by(user_id=a.id).update(
                    {'read_at': datetime(2025, 3, 14, 23, 50)})
                db.query(ReadHistory).filter_by(user_id=b.id).update(
                    {'read_at': datetime(2025, 3, 15, 0, 5)})
                db.commit()

            from src.delivery.user_retention import get_user_status, _status_batches

            async def concurrent_status():
                reads.clear()
                results = await asyncio.gather(*(
                    get_user_status(uid) for uid in ['reader-a', 'reader-b'] * 50))
                assert len(reads) == 3, len(reads)  # users, distinct dates, one phone
                for a, b in zip(results[::2], results[1::2]):
                    assert a['history'] == {'2025-03-14': True}
                    assert a['current_streak'] == a['best_streak'] == 7
                    assert a['phone'] == '+12025550101'
                    assert b['history'] == {'2025-03-15': True}
                    assert b['phone'] is None and b['current_streak'] == 1
                group = await asyncio.gather(*(
                    get_user_status(f'first-{i}') for i in range(130)))
                assert all(row['history'] == {} for row in group)
                assert not _status_batches

            asyncio.run(concurrent_status())
            with SessionLocal() as db:
                assert db.query(User).filter(User.firebase_uid.like('first-%')).count() == 130
                a = db.query(User).filter_by(firebase_uid='reader-a').one()
                a.notification_preferences = {'smsEnabled': False}
                db.commit()
            assert request('GET', status_path)['phone'] is None
            print('PASS account status batching, first login, date and phone isolation')
            from src.database.models import Folder
            from src.delivery.user_retention import (save_article, SaveRequest, _reader_batches,
                                                     get_saved_articles_alias)
            from fastapi import HTTPException
            with SessionLocal() as db:
                a = db.query(User).filter_by(firebase_uid='reader-a').one()
                db.add(Folder(id=88, user_id=a.id, name='Private'))
                story = db.get(VerifiedNews, 31)
                story.raw_news.url_to_image = None
                story.analysis = {'image_url': 'https://example.invalid/fallback.jpg'}
                db.commit()

            async def saves():
                concurrent = [save_article(SaveRequest(article_id='1'), 'fresh') for _ in range(80)]
                outcomes = await asyncio.gather(*concurrent,
                    save_article(SaveRequest(news_id=31, folder_id=88), 'reader-a'),
                    save_article(SaveRequest(news_id=2, folder_id=88), 'reader-b'),
                    save_article(SaveRequest(news_id=99999), 'reader-b'),
                    return_exceptions=True)
                assert sum(r['status'] == 'success' for r in outcomes[:80]) == 1
                assert sum(r['status'] == 'already_saved' for r in outcomes[:80]) == 79
                assert outcomes[80]['status'] == 'success'
                assert all(isinstance(r, HTTPException) and r.status_code == 404 for r in outcomes[81:])
                reads.clear()
                results = await asyncio.gather(*(get_saved_articles_alias(uid)
                    for uid in ['reader-a', 'reader-b', 'fresh', 'empty'] * 6))
                assert len(reads) == 1
                expected = [set(range(1, 32)), {31}, {1}, set()]
                for i, response in enumerate(results):
                    assert response.headers['cache-control'] == 'private, no-store'
                    entries = json.loads(response.body)['articles']
                    assert {entry['id'] for entry in entries} == expected[i % 4]
                    assert len(entries) == len(expected[i % 4])
                    if i % 4 == 1:
                        assert entries[0]['image_url'].endswith('/fallback.jpg')
                assert not _reader_batches

            asyncio.run(saves())
            request('POST', '/api/v2/retention/save', body={'article_id': 'broken'}, status=422)
            request('GET', '/api/v2/retention/saved/reader-b', status=403)
            request('DELETE', '/api/retention/saved/fresh', 'fresh', {'article_id': '1'})
            assert request('GET', saved, 'fresh')['articles'] == []
            print('PASS concurrent saves, private lists, image fallback, folder validation and deletion')
            from src.delivery.user_retention import HistoryRequest, track_history
            with SessionLocal() as db:
                db.add(User(firebase_uid='yesterday', last_active_date=datetime.utcnow()-timedelta(days=1),
                            current_streak=6))
                db.add(User(firebase_uid='missed', last_active_date=datetime.utcnow()-timedelta(days=3),
                            current_streak=9))
                db.commit()

            async def history_batch():
                replies = await asyncio.gather(
                    *(track_history(HistoryRequest(article_id='2'), 'new-history') for _ in range(80)),
                    track_history(HistoryRequest(news_id=1), 'yesterday'),
                    track_history(HistoryRequest(news_id=2), 'yesterday'),
                    track_history(HistoryRequest(news_id=3), 'missed'),
                    track_history(HistoryRequest(news_id=999999), 'yesterday'),
                    return_exceptions=True)
                assert all(r['streak'] == 1 for r in replies[:80])
                assert [r['streak'] for r in replies[80:83]] == [7, 7, 1]
                assert isinstance(replies[-1], HTTPException) and replies[-1].status_code == 404
                assert not _reader_batches

            asyncio.run(history_batch())
            for uid, expected in [('new-history', [2]), ('yesterday', [1, 2]), ('missed', [3])]:
                rows = request('GET', history, uid)
                assert sorted(row['id'] for row in rows) == expected
            request('POST', '/api/retention/history', 'missed', {'news_id': -1}, status=422)
            assert request('POST', '/api/v2/retention/history', 'yesterday', {'news_id': 1})['streak'] == 7
            print('PASS history batching, duplicate prevention, mixed invalid stories and daily streaks')
            with SessionLocal() as db:
                db.add(SystemConfig(config_key='maintenance_mode', config_value='true'))
                db.commit()
            request('GET', saved, status=503)
            with SessionLocal() as db:
                db.query(SystemConfig).filter_by(config_key='maintenance_mode').one().config_value = 'false'
                db.commit()
            assert len(request('GET', saved)['articles']) == 31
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
