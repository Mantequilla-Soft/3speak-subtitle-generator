"""
Mirror `subtitles-summaries` (Mongo) into a Meilisearch index for search.

Mongo stays the source of truth; this only pushes documents whose `updated_at`
moved past the last sync watermark (kept in Mongo, collection
`subtitles-summary-sync`). Safe to restart at any time.

  python src/search_sync.py --once          one incremental pass
  python src/search_sync.py --watch 60      loop forever, every 60s
  python src/search_sync.py --full --once   re-push everything (after a
                                            settings/schema change)

Env: MEILI_URL (default http://127.0.0.1:7700), MEILI_MASTER_KEY,
     MEILI_INDEX (default videos).
"""

import argparse
import logging
import os
import re
import sys
import time
from datetime import datetime
from typing import Any, Dict, List

import requests
import yaml

import summarizer_v2 as sv2
from db_manager import DatabaseManager

logging.basicConfig(level=logging.INFO,
                    format='%(asctime)s - %(levelname)s - %(message)s',
                    handlers=[logging.StreamHandler(sys.stdout)])
logger = logging.getLogger('search_sync')

MEILI_URL = os.getenv('MEILI_URL', 'http://127.0.0.1:7700').rstrip('/')
MEILI_KEY = os.getenv('MEILI_MASTER_KEY', '')
INDEX = os.getenv('MEILI_INDEX', 'videos')
STATE_COLLECTION = 'subtitles-summary-sync'
PUSH_CHUNK = 1000

INDEX_SETTINGS = {
    # Order = relevance weight of the field for the `attribute` ranking rule.
    'searchableAttributes': [
        'title', 'suggested_title', 'summary_short_en', 'topics', 'entities',
        'search_keywords', 'summary_en', 'takeaways', 'chapter_titles',
        'summary_short_orig', 'summary_orig', 'hive_tags', 'author',
    ],
    'filterableAttributes': [
        'author', 'language', 'content_kind', 'video_type', 'hive_tags',
        'topics', 'created_ts', 'taxonomy', 'format', 'genre', 'sensitive',
        'kids_safe', 'countries', 'entity_types', 'effort', 'promotional',
        'origin', 'ai_signals', 'contest_entry', 'has_chapters',
    ],
    'sortableAttributes': ['created_ts', 'effort'],
    'displayedAttributes': ['*'],
    'typoTolerance': {'disableOnAttributes': ['author']},
    'pagination': {'maxTotalHits': 2000},
}

_ID_UNSAFE = re.compile(r'[^A-Za-z0-9_-]')


def doc_id(author: str, permlink: str) -> str:
    # Meilisearch ids allow [A-Za-z0-9_-]; Hive names may contain dots.
    return _ID_UNSAFE.sub('_', author) + '__' + _ID_UNSAFE.sub('_', permlink)


def _meili(method: str, path: str, **kw) -> Any:
    headers = {'Authorization': f'Bearer {MEILI_KEY}'} if MEILI_KEY else {}
    r = requests.request(method, f'{MEILI_URL}{path}', headers=headers, timeout=60, **kw)
    r.raise_for_status()
    return r.json() if r.content else None


def wait_task(task: Dict[str, Any], timeout: int = 600) -> None:
    uid, t0 = task['taskUid'], time.time()
    while time.time() - t0 < timeout:
        t = _meili('GET', f'/tasks/{uid}')
        if t['status'] == 'succeeded':
            return
        if t['status'] in ('failed', 'canceled'):
            raise RuntimeError(f"Meilisearch task {uid} {t['status']}: {t.get('error')}")
        time.sleep(0.5)
    raise TimeoutError(f'Meilisearch task {uid} still running after {timeout}s')


def ensure_index() -> None:
    try:
        _meili('GET', f'/indexes/{INDEX}')
    except requests.HTTPError as e:
        if e.response is None or e.response.status_code != 404:
            raise
        wait_task(_meili('POST', '/indexes', json={'uid': INDEX, 'primaryKey': 'id'}))
        logger.info(f"Created index '{INDEX}'")
    wait_task(_meili('PATCH', f'/indexes/{INDEX}/settings', json=INDEX_SETTINGS))


def to_search_doc(d: Dict[str, Any]) -> Dict[str, Any]:
    summary = d.get('summary') or {}
    en = summary.get('en') or {}
    lang = d.get('language') or ''
    orig = (summary.get(lang) or {}) if lang and lang != 'en' else {}
    created = d.get('video_created_at')
    cl = d.get('classification') or {}
    cu = d.get('curation') or {}
    st = d.get('suggested_title') or {}
    ents = d.get('entities') or []
    # v2.x docs stored entities as plain strings; v3 as typed objects.
    names = [e['name'] if isinstance(e, dict) else e for e in ents]
    chapters = d.get('chapters') or []
    url_permlink = d.get('hive_permlink') or d['permlink']
    return {
        'id': doc_id(d['author'], d['permlink']),
        'author': d['author'],
        'permlink': d['permlink'],
        'hive_permlink': d.get('hive_permlink'),
        'url': f"https://3speak.tv/watch?v={d['author']}/{url_permlink}",
        'title': d.get('title') or '',
        'language': lang,
        'content_kind': d.get('content_kind'),
        'video_type': d.get('video_type'),
        'summary_short_en': en.get('short', ''),
        'summary_en': en.get('detailed', ''),
        'summary_short_orig': orig.get('short', ''),
        'summary_orig': orig.get('detailed', ''),
        'topics': d.get('topics') or [],
        'entities': names,
        'entity_types': sorted({e['type'] for e in ents if isinstance(e, dict)}),
        'countries': d.get('countries') or [],
        'search_keywords': d.get('search_keywords') or [],
        'takeaways': d.get('takeaways') or [],
        'chapters': chapters,
        'chapter_titles': [c.get('title_en', '') for c in chapters]
                          + [c['title_original'] for c in chapters if c.get('title_original')],
        'has_chapters': bool(chapters),
        'suggested_title': ' / '.join(v for v in (st.get('en'), st.get('original')) if v),
        'suggested_title_en': st.get('en') or '',
        'taxonomy': cl.get('topics') or [],
        'format': cl.get('format'),
        'genre': cl.get('genre') or None,
        'sensitive': cl.get('sensitive') or [],
        'kids_safe': cl.get('kids_safe'),
        'effort': cu.get('effort'),
        'promotional': cu.get('promotional'),
        'origin': cu.get('origin'),
        'ai_signals': cu.get('ai_signals') or [],
        'contest_entry': cu.get('contest_entry'),
        'hive_tags': d.get('hive_tags') or [],
        'created_ts': int(created.timestamp()) if isinstance(created, datetime) else None,
    }


def sync_once(db: DatabaseManager, full: bool = False) -> int:
    state_col = db.db[STATE_COLLECTION]
    state = state_col.find_one({'_id': INDEX}) or {}
    since = None if full else state.get('watermark')

    query: Dict[str, Any] = {'summary.en.short': {'$exists': True}}
    if since:
        query['updated_at'] = {'$gt': since}
    cur = sv2.summaries_collection(db).find(query).sort('updated_at', 1)

    pushed, batch, newest = 0, [], since
    tasks: List[Dict[str, Any]] = []
    for d in cur:
        batch.append(to_search_doc(d))
        newest = d['updated_at']
        if len(batch) >= PUSH_CHUNK:
            tasks.append(_meili('POST', f'/indexes/{INDEX}/documents', json=batch))
            pushed += len(batch)
            batch = []
    if batch:
        tasks.append(_meili('POST', f'/indexes/{INDEX}/documents', json=batch))
        pushed += len(batch)
    for t in tasks:
        wait_task(t)

    # Advance the watermark only after Meilisearch confirmed every task.
    if newest and newest != since:
        state_col.update_one({'_id': INDEX},
                             {'$set': {'watermark': newest, 'synced_at': datetime.now()}},
                             upsert=True)
    if pushed:
        logger.info(f"Pushed {pushed} documents to '{INDEX}'")
    return pushed


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--config', default='/app/config.yaml')
    p.add_argument('--once', action='store_true')
    p.add_argument('--watch', type=int, default=0, help='seconds between passes')
    p.add_argument('--full', action='store_true', help='ignore the watermark')
    args = p.parse_args()

    with open(args.config) as f:
        db = DatabaseManager(yaml.safe_load(f))

    ensure_index()
    full = args.full
    while True:
        try:
            sync_once(db, full=full)
            full = False
        except Exception as e:
            logger.error(f"Sync pass failed: {e}")
            if args.once:
                raise
        if args.once or not args.watch:
            return
        time.sleep(args.watch)


if __name__ == '__main__':
    main()
