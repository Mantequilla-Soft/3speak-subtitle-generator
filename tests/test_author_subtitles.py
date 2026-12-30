"""
Tests for the author's own subtitles as the source of the translations
(src/author_subtitles.py, the write guard in db_manager.save_subtitle, and the
two passes in main.py that use them). No database, model or network: a small
in-memory collection stands in for MongoDB and every model is a stub.

    python3 -m unittest discover -s tests -v
"""

import copy
import os
import sys
import types
import unittest
from datetime import datetime
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'src'))

import author_subtitles as A  # noqa: E402

CID_A = 'Qm' + 'a' * 44
CID_B = 'Qm' + 'b' * 44
SRT = (
    '1\n00:00:01,000 --> 00:00:02,500\nHello there\n\n'
    '2\n00:00:03,000 --> 00:00:05,000\nTwo rows\nin one line\n\n'
)


# ── an in-memory stand-in for a pymongo collection ─────────────────────────

class _Result:
    def __init__(self, matched=0, upserted_id=None):
        self.matched_count = matched
        self.upserted_id = upserted_id


_MISSING = object()


def _get(doc, path):
    cur = doc
    for part in path.split('.'):
        if not isinstance(cur, dict) or part not in cur:
            return _MISSING
        cur = cur[part]
    return cur


def _set(doc, path, value):
    parts = path.split('.')
    cur = doc
    for part in parts[:-1]:
        cur = cur.setdefault(part, {})
    cur[parts[-1]] = copy.deepcopy(value)


class FakeCollection:
    """find_one / update_one / insert_one with the operators the code uses."""

    def __init__(self, docs=None):
        self.docs = [copy.deepcopy(d) for d in (docs or [])]
        self.before_update = None  # runs before each update_one (to simulate a race)

    def _matches(self, doc, flt):
        for key, want in flt.items():
            have = _get(doc, key)
            if isinstance(want, dict) and '$exists' in want:
                if (have is not _MISSING) != want['$exists']:
                    return False
            elif have is _MISSING or have != want:
                return False
        return True

    def find_one(self, flt, projection=None):
        for doc in self.docs:
            if self._matches(doc, flt):
                return copy.deepcopy(doc)
        return None

    def insert_one(self, doc):
        self.docs.append(copy.deepcopy(doc))

    def update_one(self, flt, update, upsert=False):
        if self.before_update:
            hook, self.before_update = self.before_update, None
            hook(self)
        for doc in self.docs:
            if self._matches(doc, flt):
                for path, value in update.get('$set', {}).items():
                    _set(doc, path, value)
                return _Result(matched=1)
        if not upsert:
            return _Result()
        doc = {k: v for k, v in flt.items() if not isinstance(v, dict)}
        for path, value in {**update.get('$setOnInsert', {}), **update.get('$set', {})}.items():
            _set(doc, path, value)
        self.docs.append(doc)
        return _Result(upserted_id=len(self.docs))

    def row(self, author, permlink):
        return self.find_one({'author': author, 'permlink': permlink})


def fake_db(subtitles=(), embed=()):
    """A real DatabaseManager over in-memory collections (pymongo stubbed)."""
    pymongo = types.ModuleType('pymongo')
    pymongo.MongoClient = object
    pymongo.errors = types.SimpleNamespace(ServerSelectionTimeoutError=Exception)
    with mock.patch.dict(sys.modules, {'pymongo': pymongo}):
        sys.modules.pop('db_manager', None)
        import db_manager
    sys.modules.pop('db_manager', None)
    db = object.__new__(db_manager.DatabaseManager)
    db.subtitles_collection = FakeCollection(subtitles)
    db.embed_collection = FakeCollection(embed)
    db.embed_audio_collection = FakeCollection()
    db.videos_collection = FakeCollection()
    return db


# ── the pure helpers ────────────────────────────────────────────────────────

class TestParseSrt(unittest.TestCase):
    def test_cues_with_times_and_rows(self):
        self.assertEqual(A.parse_srt(SRT), [
            {'start': 1.0, 'end': 2.5, 'text': 'Hello there'},
            {'start': 3.0, 'end': 5.0, 'text': 'Two rows\nin one line'},
        ])

    def test_what_other_editors_write(self):
        text = '\ufeff00:00:04.2 --> 00:00:05.000\r\nNo index, dots\r\n\r\n1\r\n00:00:00,000 --> 00:00:01,000\r\nFirst\r\n'
        self.assertEqual(A.parse_srt(text), [
            {'start': 0.0, 'end': 1.0, 'text': 'First'},
            {'start': 4.2, 'end': 5.0, 'text': 'No index, dots'},
        ])

    def test_broken_blocks_are_skipped(self):
        text = ('1\nnot a time\nWords\n\n'
                '2\n00:00:05,000 --> 00:00:04,000\nBackwards\n\n'
                '3\n00:00:06,000 --> 00:00:07,000\n\n'
                '4\n00:00:08,000 --> 00:00:09,000\nKept\n')
        self.assertEqual(A.parse_srt(text), [{'start': 8.0, 'end': 9.0, 'text': 'Kept'}])

    def test_nothing(self):
        self.assertEqual(A.parse_srt(None), [])
        self.assertEqual(A.parse_srt('<html>502 Bad Gateway</html>'), [])

    def test_two_rows_are_one_sentence_to_the_model(self):
        self.assertEqual(A.for_translation(A.parse_srt(SRT))[1]['text'], 'Two rows in one line')


class TestPickSource(unittest.TestCase):
    def row(self, lang, cid, at, listed=None):
        return {'subtitles': {lang: listed or cid},
                'subtitle_source': {'lang': lang, 'cid': cid, 'at': at, 'by': 'alice'}}

    def test_the_newest_of_the_two_rows(self):
        old = self.row('en', CID_A, datetime(2026, 12, 1))
        new = self.row('de', CID_B, datetime(2026, 12, 2))
        self.assertEqual(A.pick_source([old, new]), {'lang': 'de', 'cid': CID_B, 'at': datetime(2026, 12, 2)})
        self.assertEqual(A.pick_source([new, old])['cid'], CID_B)

    def test_none_without_a_source(self):
        self.assertIsNone(A.pick_source([{}, None, {'subtitles': {'en': CID_A}}]))

    def test_a_stale_or_malformed_source_is_ignored(self):
        stale = self.row('en', CID_A, datetime(2026, 12, 3), listed=CID_B)
        bad_cid = self.row('en', '../../etc', datetime(2026, 12, 3))
        not_a_dict = {'subtitle_source': 'en', 'subtitles': {'en': CID_A}}
        no_date = self.row('fr', CID_A, 'yesterday')
        self.assertEqual(A.pick_source([stale, bad_cid, not_a_dict, no_date])['lang'], 'fr')


class TestPlan(unittest.TestCase):
    SOURCE = {'lang': 'en', 'cid': CID_A}

    def test_every_target_but_the_source_and_the_authors_own(self):
        self.assertEqual(
            A.plan_languages(['en', 'es', 'de', 'fr', 'es'], self.SOURCE, {'de'}, None,
                             supported={'en', 'es', 'de', 'fr'}),
            ['es', 'fr'])

    def test_already_translated_from_this_file_is_skipped_an_older_file_is_not(self):
        made_from = {'es': CID_A, 'fr': CID_B}
        self.assertEqual(
            A.plan_languages(['es', 'fr'], self.SOURCE, set(), made_from, supported={'es', 'fr'}),
            ['fr'])

    def test_unsupported_languages_are_left_out(self):
        self.assertEqual(A.plan_languages(['xx', 'es'], self.SOURCE, set(), {}, supported={'es'}), ['es'])

    def test_protected_is_every_authored_language_on_either_row(self):
        rows = [{'subtitle_edits': {'en': {'by': 'a'}, 'pt': None}}, {}, None,
                {'subtitle_edits': {'de': {'by': 'a', 'created': True}}}]
        self.assertEqual(A.protected_languages(rows), {'en', 'de'})


class FakeResponse:
    def __init__(self, status=200, body=b''):
        self.status_code = status
        self.body = body
        self.closed = False

    def iter_content(self, size):
        for i in range(0, len(self.body), size):
            yield self.body[i:i + size]

    def close(self):
        self.closed = True


class FakeHttp:
    def __init__(self, answers):
        self.answers = answers  # url -> FakeResponse or Exception
        self.calls = []

    def _answer(self, url):
        self.calls.append(url)
        a = self.answers.get(url, FakeResponse(404))
        if isinstance(a, Exception):
            raise a
        return a

    def post(self, url, params=None, **kw):
        return self._answer(f"{url}?arg={params['arg']}")

    def get(self, url, **kw):
        return self._answer(url)


class TestFetch(unittest.TestCase):
    API = 'http://node:5001'
    URLS = ['https://proxy/{cid}', 'https://gw/ipfs/{cid}']
    CAT = f'http://node:5001/api/v0/cat?arg={CID_A}'

    def test_the_node_next_door_first(self):
        http = FakeHttp({self.CAT: FakeResponse(body=SRT.encode())})
        self.assertEqual(A.fetch_srt(CID_A, self.API, self.URLS, http=http), SRT)
        self.assertEqual(http.calls, [self.CAT])

    def test_then_each_url_skipping_failures_and_pages_that_are_not_srt(self):
        http = FakeHttp({
            self.CAT: ConnectionError('down'),
            f'https://proxy/{CID_A}': FakeResponse(body=b'<html>error</html>'),
            f'https://gw/ipfs/{CID_A}': FakeResponse(body=SRT.encode()),
        })
        self.assertEqual(A.fetch_srt(CID_A, self.API, self.URLS, http=http), SRT)
        self.assertEqual(len(http.calls), 3)

    def test_none_when_nobody_has_it(self):
        self.assertIsNone(A.fetch_srt(CID_A, None, self.URLS, http=FakeHttp({})))

    def test_an_oversized_file_is_refused(self):
        huge = FakeResponse(body=SRT.encode() + b'x' * (A.MAX_SRT_BYTES + 1))
        http = FakeHttp({self.CAT: huge, f'https://proxy/{CID_A}': FakeResponse(body=SRT.encode())})
        self.assertIsNone(A.fetch_srt(CID_A, self.API, self.URLS, http=http))
        self.assertTrue(huge.closed)

    def test_only_a_bare_cid_is_ever_put_in_a_url(self):
        http = FakeHttp({})
        self.assertIsNone(A.fetch_srt('Qm123/../../x', self.API, self.URLS, http=http))
        self.assertEqual(http.calls, [])

    def test_urls_from_config(self):
        cfg = {'ipfs': {'gateways': ['https://a/ipfs/', 'https://b/ipfs']}}
        self.assertEqual(A.fetch_urls_from_config(cfg),
                         A.DEFAULT_FETCH_URLS + ['https://a/ipfs/{cid}', 'https://b/ipfs/{cid}'])
        cfg['author_subtitles'] = {'fetch_urls': ['https://own/{cid}']}
        self.assertEqual(A.fetch_urls_from_config(cfg)[0], 'https://own/{cid}')


# ── the write guard ──────────────────────────────────────────────────────────

class TestSaveSubtitleGuard(unittest.TestCase):
    def test_an_authored_language_is_never_written_over_on_either_row(self):
        db = fake_db(
            subtitles=[
                {'author': 'alice', 'permlink': 'up1', 'subtitles': {'en': 'QmAuthor'},
                 'subtitle_edits': {'en': {'by': 'alice'}}},
                # the Shorts editor's captions, saved on the Hive post's row
                {'author': 'alice', 'permlink': 'post1', 'subtitles': {'es': 'QmShortsEs'},
                 'subtitle_edits': {'es': {'by': 'alice', 'created': True}}},
            ],
            embed=[{'owner': 'alice', 'permlink': 'up1', 'hive_permlink': 'post1'}],
        )
        self.assertFalse(db.save_subtitle('alice', 'up1', 'QmVideo', 'en', 'QmWhisper', video_type='embed'))
        self.assertTrue(db.save_subtitle('alice', 'up1', 'QmVideo', 'es', 'QmMadeEs', video_type='embed'))
        col = db.subtitles_collection
        self.assertEqual(col.row('alice', 'up1')['subtitles'], {'en': 'QmAuthor', 'es': 'QmMadeEs'})
        self.assertEqual(col.row('alice', 'post1')['subtitles'], {'es': 'QmShortsEs', 'en': 'QmWhisper'})
        self.assertEqual(len(col.docs), 2)

    def test_a_missing_row_is_made_and_the_source_file_recorded(self):
        db = fake_db(embed=[{'owner': 'bob', 'permlink': 'up2', 'hive_permlink': 'post2'}])
        self.assertTrue(db.save_subtitle('bob', 'up2', 'QmV', 'fr', 'QmFr', video_type='embed', source_cid=CID_A))
        own = db.subtitles_collection.row('bob', 'up2')
        self.assertEqual(own['subtitles'], {'fr': 'QmFr'})
        self.assertEqual(own['subtitle_from'], {'fr': CID_A})
        self.assertTrue(own['isEmbed'])
        alias = db.subtitles_collection.row('bob', 'post2')
        self.assertEqual(alias['subtitle_from'], {'fr': CID_A})
        self.assertEqual((alias['is_alias'], alias['embed_permlink']), (True, 'up2'))

    def test_the_author_saving_between_the_two_writes_still_wins(self):
        db = fake_db()

        def author_saves(col):
            col.docs.append({'author': 'c', 'permlink': 'v', 'subtitles': {'en': 'QmAuthor'},
                             'subtitle_edits': {'en': {'by': 'c'}}})
        db.subtitles_collection.before_update = author_saves
        self.assertFalse(db.save_subtitle('c', 'v', 'QmV', 'en', 'QmWhisper'))
        self.assertEqual(db.subtitles_collection.row('c', 'v')['subtitles'], {'en': 'QmAuthor'})

    def test_fill_alias_row(self):
        db = fake_db(
            subtitles=[
                {'author': 'd', 'permlink': 'up', 'subtitles': {'en': 'QmEn', 'sw': 'QmSw', 'es': 'QmEs'},
                 'summary_en': 'A summary', 'meta_cid': 'QmMeta', 'video_cid': 'QmV'},
                {'author': 'd', 'permlink': 'post', 'subtitles': {'en': 'QmAuthorEn'},
                 'subtitle_edits': {'en': {'by': 'd'}, 'es': {'by': 'd'}}, 'meta_cid': 'QmOwnMeta'},
            ],
            embed=[{'owner': 'd', 'permlink': 'up', 'hive_permlink': 'post'}],
        )
        db.fill_alias_row('d', 'up', 'embed')
        alias = db.subtitles_collection.row('d', 'post')
        self.assertEqual(alias['subtitles'], {'en': 'QmAuthorEn', 'sw': 'QmSw'})
        self.assertEqual((alias['summary_en'], alias['meta_cid'], alias['video_cid']),
                         ('A summary', 'QmOwnMeta', 'QmV'))


# ── the two passes in main.py ───────────────────────────────────────────────

LANGS = {'en': 'eng_Latn', 'es': 'spa_Latn', 'fr': 'fra_Latn', 'de': 'deu_Latn', 'sw': 'swh_Latn'}


def _load_main():
    """main.py with every model module stubbed: only the orchestration runs."""
    def module(name, **attrs):
        m = types.ModuleType(name)
        m.__dict__.update(attrs)
        return m

    class NoAudioError(Exception):
        pass

    class NoSpeechError(Exception):
        pass

    stubs = {
        'pymongo': module('pymongo', MongoClient=object,
                          errors=types.SimpleNamespace(ServerSelectionTimeoutError=Exception)),
        'ipfs_fetcher': module('ipfs_fetcher', IPFSFetcher=object),
        'transcriber': module('transcriber', Transcriber=object, NoAudioError=NoAudioError,
                              NoSpeechError=NoSpeechError),
        'translator': module('translator', Translator=object, LANGUAGE_MAP=LANGS),
        'tagger': module('tagger', ContentTagger=object),
        'tag_live_v2': module('tag_live_v2', tag_video_v2=lambda *a, **k: None),
        'subtitle_generator': module('subtitle_generator', SubtitleGenerator=object),
        'summarizer': module('summarizer', Summarizer=object),
        'summarizer_v2': module('summarizer_v2', guess_language=lambda meta: None,
                                segment_cues=lambda s: s, timestamped_text=lambda c: ''),
        'hive_client': module('hive_client', **{n: (lambda *a, **k: None) for n in (
            'fetch_hive_post', 'fetch_hive_title', 'fetch_incubation_post',
            'parse_embed_url', 'filename_to_title', 'is_generic_title')}),
    }
    with mock.patch.dict(sys.modules, stubs):
        for name in ('main', 'db_manager'):
            sys.modules.pop(name, None)
        import main
    for name in ('main', 'db_manager'):
        sys.modules.pop(name, None)
    return main


class Seg:
    def __init__(self, start, end, text):
        self.start, self.end, self.text = start, end, text


class FakeTranslator:
    def __init__(self):
        self.calls = []

    def translate_segments(self, segments, src, tgt):
        self.calls.append((src, tgt, [s['text'] for s in segments]))
        return [{**s, 'text': f"[{tgt}] {s['text']}"} for s in segments]

    def translate_text(self, text, src, tgt):
        return text


class FakeSubtitleGen:
    def __init__(self):
        self.written = {}  # lang -> segments

    def create_subtitle_path(self, author, permlink, lang):
        return f'/nowhere/{author}/{permlink}.{lang}.srt'

    def generate_srt(self, segments, path):
        self.written[path.rsplit('.', 2)[-2]] = segments
        return True

    def validate_srt(self, path):
        return True

    def create_meta_path(self, *a):
        return '/nowhere/meta.json'

    def write_meta(self, *a, **k):
        pass


class FakeIpfs:
    ipfs_api_url = 'http://node:5001'

    def __init__(self):
        self.downloads = 0
        self.added = 0

    def download_hls_video(self, *a):
        self.downloads += 1
        return '/nowhere/video.mp4'

    def add_to_ipfs(self, path):
        self.added += 1
        lang = path.rsplit('.', 2)[-2]
        return f'QmMade{lang.capitalize()}'

    def cleanup_video(self, path):
        return True


class FakeTranscriber:
    def __init__(self, language='en'):
        self.language = language

    def transcribe(self, path, **k):
        return [Seg(0, 2, 'whisper one'), Seg(2, 4, 'whisper two')], self.language, self.language

    def apply_corrections(self, segments, corrections):
        return segments

    def get_transcript_text(self, segments):
        return ' '.join(s.text for s in segments)

    def get_segments_for_language(self, segments):
        return [{'start': s.start, 'end': s.end, 'text': s.text} for s in segments]


class TestPasses(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.main = _load_main()

    def service(self, subtitles, transcriber_lang='en', srt=SRT):
        svc = object.__new__(self.main.SubtitleService)
        svc.config = {'processing': {'cleanup_after_processing': True}}
        svc.db = fake_db(subtitles=subtitles,
                         embed=[{'owner': 'alice', 'permlink': 'up1', 'hive_permlink': 'post1'}])
        svc.db.get_hotwords = lambda: []
        svc.db.get_corrections = lambda: []
        svc.db.save_tags = lambda *a, **k: True
        svc.translator = FakeTranslator()
        svc.subtitle_gen = FakeSubtitleGen()
        svc.ipfs_fetcher = FakeIpfs()
        svc.transcriber = FakeTranscriber(transcriber_lang)
        svc.tagger = types.SimpleNamespace(
            generate_tags=lambda *a, **k: {'tags': [], 'scores': {}, 'evidence': [], 'model': 'x'},
            classifier=None, build_classifier_input=lambda *a: '')
        svc.summary_v2_enabled = False
        svc.summarizer = None
        svc.language_configs = [{'code': c} for c in ('en', 'es', 'fr', 'de')]
        svc.premium_language_configs = []
        svc._premium_users = set()
        svc.enable_local_save = False
        svc.enable_ipfs_pin = True
        svc.enable_remote_pin = False
        svc.enable_mongo_write = True
        svc.remote_pin_url = ''
        svc.author_fetch_urls = ['https://proxy/{cid}']
        svc.fetches = []

        def fetch(cid, api_url, urls, **k):
            svc.fetches.append(cid)
            return srt
        patcher = mock.patch.object(self.main, 'fetch_srt', fetch)
        patcher.start()
        self.addCleanup(patcher.stop)
        return svc

    VIDEO = {'owner': 'alice', 'permlink': 'up1', 'hive_permlink': 'post1',
             '_video_type': 'embed', 'manifest_cid': 'QmManifest'}

    def author_rows(self, processed, made_from=None):
        source = {'lang': 'en', 'cid': CID_A, 'at': datetime(2026, 12, 30), 'by': 'alice'}
        own = {'author': 'alice', 'permlink': 'up1',
               'subtitles': {'en': CID_A, 'es': 'QmWhisperEs', 'de': 'QmAuthorDe'},
               'subtitle_edits': {'en': {'by': 'alice', 'source': True}, 'de': {'by': 'alice'}},
               'subtitle_source': source,
               'summary_en': 'About the video', 'title_translations': {'en': 'T'}}
        if processed:
            own.update(processing_seconds=90, video_duration_seconds=300)
        if made_from:
            own['subtitle_from'] = made_from
        post = {'author': 'alice', 'permlink': 'post1', 'subtitles': {'en': CID_A},
                'subtitle_edits': {'en': {'by': 'alice', 'source': True}},
                'subtitle_source': source, 'is_alias': True, 'embed_permlink': 'up1'}
        return [own, post]

    def test_processed_video_only_translations_from_the_authors_lines(self):
        svc = self.service(self.author_rows(processed=True))
        self.assertTrue(svc.process_video(dict(self.VIDEO)))
        self.assertEqual(svc.ipfs_fetcher.downloads, 0)
        # es, fr from the author's lines; en is theirs, de they wrote themselves
        self.assertEqual([(s, t) for s, t, _ in svc.translator.calls], [('en', 'es'), ('en', 'fr')])
        self.assertEqual(svc.translator.calls[0][2], ['Hello there', 'Two rows in one line'])
        self.assertEqual(svc.subtitle_gen.written['es'][1],
                         {'start': 3.0, 'end': 5.0, 'text': '[es] Two rows in one line'})
        own = svc.db.subtitles_collection.row('alice', 'up1')
        self.assertEqual(own['subtitles'], {'en': CID_A, 'es': 'QmMadeEs', 'de': 'QmAuthorDe', 'fr': 'QmMadeFr'})
        self.assertEqual(own['subtitle_from'], {'es': CID_A, 'fr': CID_A})
        post = svc.db.subtitles_collection.row('alice', 'post1')
        # the post's row gets the translations, and what it lacked from before it was linked
        self.assertEqual(post['subtitles'], {'en': CID_A, 'es': 'QmMadeEs', 'fr': 'QmMadeFr', 'de': 'QmAuthorDe'})
        self.assertEqual(post['summary_en'], 'About the video')

    def test_nothing_new_means_no_fetch_and_no_translation(self):
        svc = self.service(self.author_rows(processed=True, made_from={'es': CID_A, 'fr': CID_A}))
        self.assertTrue(svc.process_video(dict(self.VIDEO)))
        self.assertEqual((svc.fetches, svc.translator.calls), ([], []))

    def test_an_unreadable_file_changes_nothing(self):
        svc = self.service(self.author_rows(processed=True), srt=None)
        self.assertTrue(svc.process_video(dict(self.VIDEO)))
        self.assertEqual(svc.translator.calls, [])
        self.assertEqual(svc.db.subtitles_collection.row('alice', 'up1')['subtitles']['es'], 'QmWhisperEs')

    def test_first_pass_translates_from_the_author_not_the_transcript(self):
        svc = self.service(self.author_rows(processed=False), transcriber_lang='sw')
        self.assertTrue(svc.process_video(dict(self.VIDEO)))
        self.assertEqual(svc.ipfs_fetcher.downloads, 1)
        calls = [(s, t) for s, t, _ in svc.translator.calls]
        self.assertEqual(calls, [('en', 'es'), ('en', 'fr')])
        own = svc.db.subtitles_collection.row('alice', 'up1')
        # The spoken language is not on the list: its own transcript track still comes
        self.assertEqual(svc.subtitle_gen.written['sw'][0]['text'], 'whisper one')
        self.assertEqual(own['subtitles']['sw'], 'QmMadeSw')
        self.assertNotIn('sw', own.get('subtitle_from', {}))
        self.assertEqual(own['subtitles']['de'], 'QmAuthorDe')
        self.assertEqual(own['processing_seconds'] >= 0, True)

    def test_without_an_author_track_nothing_changes(self):
        rows = [{'author': 'alice', 'permlink': 'up1', 'subtitles': {'es': 'QmOldEs'},
                 'summary_en': 'x', 'title_translations': {'en': 'T'}}]
        svc = self.service(rows)
        self.assertTrue(svc.process_video(dict(self.VIDEO)))
        calls = [(s, t) for s, t, _ in svc.translator.calls]
        self.assertEqual(calls, [('en', 'fr'), ('en', 'de')])
        own = svc.db.subtitles_collection.row('alice', 'up1')
        self.assertEqual(own['subtitles'], {'es': 'QmOldEs', 'en': 'QmMadeEn', 'fr': 'QmMadeFr', 'de': 'QmMadeDe'})
        self.assertNotIn('subtitle_from', own)
        self.assertEqual(svc.fetches, [])

    def test_saved_while_the_video_was_processed(self):
        svc = self.service([{'author': 'alice', 'permlink': 'up1', 'summary_en': 'x',
                             'title_translations': {'en': 'T'}}])
        real_store = svc._store_track
        rows = self.author_rows(processed=False)

        def store(*a, **k):
            # The author's save lands while the transcript's tracks are written
            col = svc.db.subtitles_collection
            if not col.row('alice', 'up1').get('subtitle_source'):
                for doc in col.docs:
                    if doc['permlink'] == 'up1':
                        doc.update(subtitle_source=rows[0]['subtitle_source'],
                                   subtitle_edits={'en': {'by': 'alice', 'source': True}})
                        doc.setdefault('subtitles', {})['en'] = CID_A
            return real_store(*a, **k)
        svc._store_track = store
        self.assertTrue(svc.process_video(dict(self.VIDEO)))
        own = svc.db.subtitles_collection.row('alice', 'up1')
        self.assertEqual(own['subtitles']['en'], CID_A)
        self.assertEqual(own['subtitle_from'], {'es': CID_A, 'fr': CID_A, 'de': CID_A})
        self.assertEqual(own['subtitles']['fr'], 'QmMadeFr')


if __name__ == '__main__':
    unittest.main()
