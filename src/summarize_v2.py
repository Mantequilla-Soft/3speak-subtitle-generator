"""
Backfill video summaries v2 (Claude) for already-transcribed videos.

Commands (run inside the container, see docker-compose `summary-v2` service):

  sample  --n 50          Realtime calls on a stratified random sample; writes a
                          side-by-side report (old BART summary vs new) to
                          /app/temp/summary_v2_sample.md and the summaries to
                          Mongo (unless --no-write). Use this to judge quality
                          and measure real cost per video before the full run.
  submit  [--limit N]     Build requests for every video still lacking a
                          summary at the current PROMPT_VERSION and submit them
                          as Message Batches (50% price). Batch ids and the
                          custom_id -> video mapping go to Mongo, so nothing is
                          lost if the container stops.
  collect [--wait]        Fetch results of ended batches into Mongo. With
                          --wait, polls until every open batch has ended.
  status                  Coverage and open batches.
  one OWNER/PERMLINK      Realtime summary of a single video, printed.
  promote [--no-pin]      Publish current summaries to the legacy surfaces:
                          `summary_en` on the subtitle doc (+ hive_permlink
                          alias), and a regenerated <permlink>.meta.json
                          (now with an `analysis` block) pinned locally and on
                          the supernode, its CID saved as meta_cid. Idempotent
                          via `summary_promoted` on the subtitle doc; failed
                          pins are simply retried by the next run.

Idempotent: `submit` skips videos that already have a current summary or sit in
an uncollected batch, so submit/collect can simply be re-run after a failure.
"""

import argparse
import hashlib
import json
import logging
import os
import random
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from typing import Any, Dict, List, Optional

import yaml
from anthropic.types.message_create_params import MessageCreateParamsNonStreaming
from anthropic.types.messages.batch_create_params import Request

import summarizer_v2 as sv2
from db_manager import DatabaseManager
from hive_client import fetch_hive_post, fetch_incubation_post
from video_meta import hive_reference, merge_hive_post, normalize_video_metadata

logging.basicConfig(level=logging.INFO,
                    format='%(asctime)s - %(levelname)s - %(message)s',
                    handlers=[logging.StreamHandler(sys.stdout)])
logging.getLogger('httpx2').setLevel(logging.WARNING)
logging.getLogger('httpx').setLevel(logging.WARNING)
logger = logging.getLogger('summarize_v2')

BATCHES_COLLECTION = 'subtitles-summary-batches'
REPORT_PATH = '/app/temp/summary_v2_sample.md'

# Sonnet 5.5 list prices, USD per 1M tokens. Batches are billed at 50%.
PRICE = {'input': 2.00, 'output': 10.00, 'cache_read': 0.10, 'cache_write': 2.50}

# Per-batch limits: the API allows 100k requests / 256 MB; stay well below.
BATCH_MAX_REQUESTS = 2000
BATCH_MAX_BYTES = 150 * 1024 * 1024


def cost_usd(usage: Dict[str, int], batch: bool = False) -> float:
    c = (usage.get('input_tokens', 0) * PRICE['input']
         + usage.get('output_tokens', 0) * PRICE['output']
         + usage.get('cache_read_input_tokens', 0) * PRICE['cache_read']
         + usage.get('cache_creation_input_tokens', 0) * PRICE['cache_write']) / 1e6
    return c * (0.5 if batch else 1.0)


def custom_id(author: str, permlink: str) -> str:
    return hashlib.sha1(f'{author}/{permlink}'.encode()).hexdigest()[:40]


# ── Input gathering ────────────────────────────────────────────────────────

def video_metadata(db: DatabaseManager, video: Optional[Dict[str, Any]],
                   fetch: bool) -> Dict[str, Any]:
    """Same resolution order as SubtitleService._video_metadata."""
    meta = normalize_video_metadata(video or {})
    if not video or (meta['body'] and meta['hive_tags']):
        return meta
    author, permlink = hive_reference(video)
    if author and permlink:
        post = db.get_hive_meta(author, permlink)
        if post is None and fetch:
            post = fetch_hive_post(author, permlink)
            if post:
                db.save_hive_meta(author, permlink, post)
        if post:
            return merge_hive_post(meta, post)
    if fetch and video.get('owner') and video.get('permlink'):
        post = fetch_incubation_post(video['owner'], video['permlink'])
        if post:
            return merge_hive_post(meta, post)
    return meta


def gather(db: DatabaseManager, cand: Dict[str, Any], fetch: bool) -> Optional[Dict[str, Any]]:
    """Everything needed to build one request; None if there is nothing to summarize."""
    author, permlink = cand['author'], cand['permlink']
    video = db.get_video_by_owner_permlink(author, permlink)
    video_type = (video or {}).get('_video_type') or (
        'audio' if cand.get('isAudio') else 'embed' if cand.get('isEmbed') else 'legacy')
    meta = video_metadata(db, video, fetch)
    text, lang, translated, duration = sv2.transcript_from_disk(
        author, permlink, cand.get('source_lang'), meta=meta)
    if not text.strip() and not meta.get('title') and not meta.get('body'):
        return None
    created = sv2.video_created_at(video)
    return {
        'author': author,
        'permlink': permlink,
        'video_type': video_type,
        'video': {
            'hive_permlink': (video or {}).get('hive_permlink'),
            'created': created,
        },
        'meta': {'title': meta.get('title') or '', 'body': meta.get('body') or '',
                 'hive_tags': list(meta.get('hive_tags') or [])[:20]},
        'transcript_words': sv2.word_count(text),
        'transcript_lang': lang,
        'old_summary': cand.get('summary_en') or '',
        'user_message': sv2.build_user_message(
            meta, text, lang, translated, duration / 60 if duration else None),
    }


def candidates(db: DatabaseManager, limit: Optional[int] = None,
               only_missing: bool = True) -> List[Dict[str, Any]]:
    """Transcribed videos (one per real video), minus done/pending ones."""
    cur = db.subtitles_collection.find(
        {'is_alias': {'$ne': True}, 'subtitles.en': {'$exists': True}},
        {'author': 1, 'permlink': 1, 'summary_en': 1, 'isEmbed': 1, 'isAudio': 1, '_id': 0},
    )
    cands = [c for c in cur if c.get('author') and c.get('permlink')]

    if only_missing:
        done = {(d['author'], d['permlink']) for d in sv2.summaries_collection(db).find(
            {'prompt_version': sv2.PROMPT_VERSION}, {'author': 1, 'permlink': 1, '_id': 0})}
        pending = set()
        for b in db.db[BATCHES_COLLECTION].find({'collected': False}, {'items': 1}):
            pending.update((i['author'], i['permlink']) for i in b['items'])
        cands = [c for c in cands
                 if (c['author'], c['permlink']) not in done
                 and (c['author'], c['permlink']) not in pending]

    langs = {}
    for t in db.tags_collection.find({'source_lang': {'$exists': True}},
                                     {'author': 1, 'permlink': 1, 'source_lang': 1, '_id': 0}):
        langs[(t.get('author'), t.get('permlink'))] = t['source_lang']
    for c in cands:
        c['source_lang'] = langs.get((c['author'], c['permlink']))

    if limit:
        cands = cands[:limit]
    return cands


def gather_many(db: DatabaseManager, cands: List[Dict[str, Any]], fetch: bool,
                workers: int = 8) -> List[Dict[str, Any]]:
    out, t0 = [], time.time()
    with ThreadPoolExecutor(workers) as ex:
        for n, item in enumerate(ex.map(lambda c: gather(db, c, fetch), cands), 1):
            if item:
                out.append(item)
            if n % 500 == 0:
                logger.info(f"  gathered {n}/{len(cands)} ({time.time() - t0:.0f}s)")
    return out


def store(db: DatabaseManager, item: Dict[str, Any], summary, usage, model, source):
    sv2.save_summary(
        db, author=item['author'], permlink=item['permlink'],
        video_type=item['video_type'], video=item['video'], meta=item['meta'],
        summary=summary, usage=usage, model=model,
        transcript_words=item['transcript_words'],
        transcript_lang=item['transcript_lang'], source=source,
    )


# ── Commands ───────────────────────────────────────────────────────────────

def cmd_sample(db, args):
    cands = candidates(db, only_missing=False)
    rnd = random.Random(args.seed)
    rnd.shuffle(cands)
    # Over-gather, then stratify by transcript length so the sample shows how
    # the summaries cope with long talks, short clips and near-empty transcripts.
    pool = gather_many(db, cands[:args.n * 6], fetch=True)
    buckets = {
        'long (>=300 words)': [i for i in pool if i['transcript_words'] >= 300],
        'medium (40-299)': [i for i in pool if 40 <= i['transcript_words'] < 300],
        'short (<40)': [i for i in pool if i['transcript_words'] < 40],
    }
    share = {'long (>=300 words)': 0.5, 'medium (40-299)': 0.25, 'short (<40)': 0.25}
    picked = []
    for name, items in buckets.items():
        picked += [(name, i) for i in items[:round(args.n * share[name])]]
    logger.info(f"Sample: {len(picked)} videos " +
                ', '.join(f"{k}={sum(1 for n, _ in picked if n == k)}" for k in buckets))

    client = sv2.make_client()

    def run(pair):
        name, item = pair
        try:
            summary, usage, model = sv2.summarize(client, item['user_message'])
            if not args.no_write:
                store(db, item, summary, usage, model, 'realtime')
            return name, item, summary, usage, model, None
        except Exception as e:
            return name, item, None, None, None, str(e)

    with ThreadPoolExecutor(args.concurrency) as ex:
        results = list(ex.map(run, picked))

    total_cost, ok = 0.0, 0
    lines = [f"# Summary v2 sample — {datetime.now():%Y-%m-%d %H:%M}",
             f"Model `{sv2.model_name()}`, effort `{sv2.effort()}`, prompt {sv2.PROMPT_VERSION}\n"]
    for name, item, summary, usage, model, err in results:
        url = f"https://3speak.tv/watch?v={item['author']}/{item['permlink']}"
        lines.append(f"## [{item['meta']['title'] or item['permlink']}]({url})")
        lines.append(f"`{item['author']}/{item['permlink']}` · {name} · "
                     f"{item['transcript_words']} words ({item['transcript_lang'] or 'no transcript'})\n")
        lines.append(f"**Old (BART):** {item['old_summary'] or '_none_'}\n")
        if err:
            lines.append(f"**ERROR:** {err}\n")
            continue
        ok += 1
        c = cost_usd(usage)
        total_cost += c
        lines.append(f"**New short:** {summary['en']['short']}\n")
        lines.append(f"**New detailed:** {summary['en']['detailed']}\n")
        if summary['original'].get('short'):
            lines.append(f"**Original ({summary['language']}) short:** {summary['original']['short']}\n")
            lines.append(f"**Original detailed:** {summary['original']['detailed']}\n")
        if summary['suggested_title']['en']:
            lines.append(f"**Suggested title:** {summary['suggested_title']['en']}"
                         + (f" / {summary['suggested_title']['original']}"
                            if summary['suggested_title']['original'] else '') + "\n")
        if summary['takeaways']:
            lines.append("**Takeaways:**\n" + '\n'.join(f"- {t}" for t in summary['takeaways']) + "\n")
        if summary['chapters']:
            lines.append("**Chapters:**\n" + '\n'.join(
                f"- {c['start']} {c['title_en']}"
                + (f" / {c['title_original']}" if c['title_original'] else '')
                for c in summary['chapters']) + "\n")
        cl, cu = summary['classification'], summary['curation']
        lines.append(f"kind `{summary['content_kind']}` · basis `{summary['summary_basis']}` · "
                     f"lang `{summary['language']}` · model `{model}`  ")
        lines.append(f"taxonomy: {', '.join(cl['topics'])} · format `{cl['format']}`"
                     f"{' · genre `' + cl['genre'] + '`' if cl['genre'] else ''}"
                     f" · sensitive {cl['sensitive'] or '—'} · kids_safe {cl['kids_safe']}  ")
        lines.append(f"curation: effort {cu['effort']} · promotional {cu['promotional']} · "
                     f"origin `{cu['origin']}` · ai {cu['ai_signals'] or '—'} · "
                     f"contest {cu['contest_entry']}{' · ' + cu['note'] if cu['note'] else ''}  ")
        lines.append(f"topics: {', '.join(summary['topics'])}  ")
        lines.append(f"keywords: {', '.join(summary['search_keywords'])}  ")
        lines.append("entities: " + (', '.join(
            f"{e['name']} ({e['type']}{'/' + e['country'] if e['country'] else ''})"
            for e in summary['entities']) or '—')
            + f" · countries: {', '.join(summary['countries']) or '—'}  ")
        lines.append(f"tokens in/out: {usage['input_tokens'] + usage['cache_read_input_tokens'] + usage['cache_creation_input_tokens']}"
                     f"/{usage['output_tokens']} · ${c:.4f}\n")

    if ok:
        per = total_cost / ok
        n_all = len(candidates(db, only_missing=False))
        lines.insert(2, f"{ok}/{len(results)} succeeded · realtime cost ${total_cost:.2f} "
                        f"(${per:.4f}/video) · projected batch backfill of {n_all} videos ≈ "
                        f"${per * n_all * 0.5:.0f} (sample skews long; real average is lower)\n")
    os.makedirs(os.path.dirname(REPORT_PATH), exist_ok=True)
    with open(REPORT_PATH, 'w', encoding='utf-8') as f:
        f.write('\n'.join(lines))
    logger.info(f"{ok}/{len(results)} ok, ${total_cost:.2f} total. Report: {REPORT_PATH}")


def cmd_one(db, args):
    author, permlink = args.video.split('/', 1)
    doc = db.subtitles_collection.find_one({'author': author, 'permlink': permlink},
                                           {'summary_en': 1, 'isEmbed': 1, 'isAudio': 1}) or {}
    tag = db.tags_collection.find_one({'author': author, 'permlink': permlink}, {'source_lang': 1}) or {}
    item = gather(db, {'author': author, 'permlink': permlink, 'source_lang': tag.get('source_lang'),
                       **{k: doc.get(k) for k in ('summary_en', 'isEmbed', 'isAudio')}}, fetch=True)
    if not item:
        sys.exit('Nothing to summarize (no transcript and no metadata).')
    summary, usage, model = sv2.summarize(sv2.make_client(), item['user_message'])
    if args.write:
        store(db, item, summary, usage, model, 'realtime')
    print(json.dumps({'summary': summary, 'usage': usage, 'model': model,
                      'cost_usd': round(cost_usd(usage), 4)}, ensure_ascii=False, indent=2))


def cmd_submit(db, args):
    cands = candidates(db, limit=args.limit)
    logger.info(f"{len(cands)} videos need a {sv2.PROMPT_VERSION} summary")
    if not cands:
        return
    client = sv2.make_client()
    col = db.db[BATCHES_COLLECTION]

    # Gather + submit chunk by chunk so a crash mid-way loses at most one chunk
    # of gathering work, and each submitted batch is recorded immediately.
    for start in range(0, len(cands), BATCH_MAX_REQUESTS):
        chunk = cands[start:start + BATCH_MAX_REQUESTS]
        items = gather_many(db, chunk, fetch=not args.no_fetch)
        if not items:
            continue
        requests, size, kept = [], 0, []
        for it in items:
            params = sv2.build_params(it['user_message'])
            size += len(json.dumps(params))
            if size > BATCH_MAX_BYTES:
                logger.warning("Batch byte cap reached; rest goes into the next run")
                break
            requests.append(Request(custom_id=custom_id(it['author'], it['permlink']),
                                    params=MessageCreateParamsNonStreaming(**params)))
            kept.append(it)
        batch = client.messages.batches.create(requests=requests)
        col.insert_one({
            'batch_id': batch.id,
            'submitted_at': datetime.now(),
            'model': sv2.model_name(),
            'prompt_version': sv2.PROMPT_VERSION,
            'collected': False,
            'items': [{
                'custom_id': custom_id(it['author'], it['permlink']),
                'author': it['author'], 'permlink': it['permlink'],
                'video_type': it['video_type'], 'video': it['video'], 'meta': {
                    'title': it['meta']['title'], 'hive_tags': it['meta']['hive_tags']},
                'transcript_words': it['transcript_words'],
                'transcript_lang': it['transcript_lang'],
            } for it in kept],
        })
        logger.info(f"Submitted batch {batch.id} with {len(kept)} requests "
                    f"({start + len(chunk)}/{len(cands)} candidates processed)")


def collect_batch(db, client, bdoc) -> bool:
    batch = client.messages.batches.retrieve(bdoc['batch_id'])
    if batch.processing_status != 'ended':
        rc = batch.request_counts
        logger.info(f"{bdoc['batch_id']}: {batch.processing_status} "
                    f"(processing={rc.processing}, succeeded={rc.succeeded}, errored={rc.errored})")
        return False
    by_id = {i['custom_id']: i for i in bdoc['items']}
    ok = failed = 0
    usage_total: Dict[str, int] = {}
    for res in client.messages.batches.results(bdoc['batch_id']):
        item = by_id.get(res.custom_id)
        if not item:
            continue
        if res.result.type == 'succeeded':
            msg = res.result.message
            try:
                summary = sv2.parse_message(msg)
                usage = sv2.usage_dict(msg)
                for k, v in usage.items():
                    usage_total[k] = usage_total.get(k, 0) + v
                store(db, item, summary, usage, msg.model, 'batch')
                ok += 1
                continue
            except sv2.SummaryError as e:
                err = str(e)
        elif res.result.type == 'errored':
            err = f"errored: {res.result.error.type}"
        else:
            err = res.result.type  # canceled / expired
        sv2.save_failure(db, item['author'], item['permlink'], err)
        failed += 1
    db.db[BATCHES_COLLECTION].update_one(
        {'_id': bdoc['_id']},
        {'$set': {'collected': True, 'collected_at': datetime.now(), 'succeeded': ok,
                  'failed': failed, 'usage': usage_total,
                  'cost_usd': round(cost_usd(usage_total, batch=True), 2)}})
    logger.info(f"{bdoc['batch_id']}: stored {ok}, failed {failed}, "
                f"cost ${cost_usd(usage_total, batch=True):.2f}")
    return True


def cmd_collect(db, args):
    client = sv2.make_client()
    while True:
        open_batches = list(db.db[BATCHES_COLLECTION].find({'collected': False}))
        if not open_batches:
            logger.info("No open batches.")
            return
        remaining = sum(not collect_batch(db, client, b) for b in open_batches)
        if not args.wait or not remaining:
            return
        time.sleep(120)


def promote_one(db, gen, ipfs, d, pin: bool, remote_url: str, force: bool) -> str:
    author, permlink = d['author'], d['permlink']
    video_type = d.get('video_type') or 'legacy'
    version = d.get('prompt_version')
    sub = db.subtitles_collection.find_one(
        {'author': author, 'permlink': permlink},
        {'title_translations': 1, 'summary_promoted': 1, '_id': 0}) or {}
    if sub.get('summary_promoted') == version and not force:
        return 'skipped'

    text = d['summary']['en']['detailed']
    db.save_summary(author, permlink, text, video_type=video_type)
    path = gen.create_meta_path(author, permlink)
    gen.write_meta(author, permlink, text, sub.get('title_translations'),
                   hive_permlink=d.get('hive_permlink'),
                   analysis=sv2.public_view(d))
    if pin:
        cid = ipfs.add_to_ipfs(path)
        if not cid:
            return 'pin_failed'
        if not ipfs.pin_remote(cid, remote_url, path):
            return 'pin_failed'   # no marker: the next run retries it
        db.save_meta_cid(author, permlink, cid, video_type=video_type)
    db.subtitles_collection.update_one(
        {'author': author, 'permlink': permlink},
        {'$set': {'summary_promoted': version}})
    return 'promoted'


def cmd_promote(db, args):
    from ipfs_fetcher import IPFSFetcher
    from subtitle_generator import SubtitleGenerator

    query = {'prompt_version': sv2.PROMPT_VERSION, 'summary.en.short': {'$exists': True}}
    docs = list(sv2.summaries_collection(db).find(query, {'usage': 0}))
    if not args.force:
        done = {(x['author'], x['permlink']) for x in db.subtitles_collection.find(
            {'summary_promoted': sv2.PROMPT_VERSION}, {'author': 1, 'permlink': 1, '_id': 0})}
        docs = [d for d in docs if (d['author'], d['permlink']) not in done]
    if args.limit:
        docs = docs[:args.limit]
    logger.info(f"{len(docs)} summaries to promote (pin={'off' if args.no_pin else 'on'})")
    if args.dry_run or not docs:
        return

    gen, ipfs = SubtitleGenerator(db.full_config), IPFSFetcher(db.full_config)
    remote_url = os.getenv('REMOTE_PIN_URL', 'https://ipfs.3speak.tv/api/v0/pin/add')
    counts: Dict[str, int] = {}
    t0 = time.time()

    def run(d):
        try:
            return promote_one(db, gen, ipfs, d, not args.no_pin, remote_url, args.force)
        except Exception as e:
            logger.warning(f"  {d['author']}/{d['permlink']}: {e}")
            return 'error'

    with ThreadPoolExecutor(args.workers) as ex:
        for n, result in enumerate(ex.map(run, docs), 1):
            counts[result] = counts.get(result, 0) + 1
            if n % 250 == 0 or n == len(docs):
                logger.info(f"  {n}/{len(docs)} {counts} ({time.time() - t0:.0f}s)")
    logger.info(f"Done: {counts}")


def cmd_status(db, args):
    col = sv2.summaries_collection(db)
    total = len(candidates(db, only_missing=False))
    current = col.count_documents({'prompt_version': sv2.PROMPT_VERSION})
    failed = col.count_documents({'error': {'$exists': True}})
    print(f"transcribed videos:        {total}")
    print(f"summaries @ {sv2.PROMPT_VERSION}:          {current}")
    print(f"with last-attempt error:   {failed}")
    spent = 0.0
    for b in db.db[BATCHES_COLLECTION].find({}, {'items': 0}).sort('submitted_at', 1):
        spent += b.get('cost_usd') or 0
        state = 'collected' if b['collected'] else 'open'
        print(f"  {b['batch_id']}  {b['submitted_at']:%Y-%m-%d %H:%M}  {state}"
              f"  ok={b.get('succeeded', '-')} failed={b.get('failed', '-')}"
              f"  ${b.get('cost_usd', '-')}")
    print(f"batch spend so far: ${spent:.2f}")


def main():
    p = argparse.ArgumentParser(description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('--config', default='/app/config.yaml')
    sub = p.add_subparsers(dest='cmd', required=True)

    s = sub.add_parser('sample')
    s.add_argument('--n', type=int, default=50)
    s.add_argument('--seed', type=int, default=7)
    s.add_argument('--concurrency', type=int, default=4)
    s.add_argument('--no-write', action='store_true')

    o = sub.add_parser('one')
    o.add_argument('video', help='owner/permlink')
    o.add_argument('--write', action='store_true')

    b = sub.add_parser('submit')
    b.add_argument('--limit', type=int)
    b.add_argument('--no-fetch', action='store_true',
                   help="don't fetch missing post metadata from Hive")

    c = sub.add_parser('collect')
    c.add_argument('--wait', action='store_true')

    sub.add_parser('status')

    pr = sub.add_parser('promote')
    pr.add_argument('--no-pin', action='store_true', help='write Mongo + meta.json only')
    pr.add_argument('--limit', type=int)
    pr.add_argument('--workers', type=int, default=4)
    pr.add_argument('--force', action='store_true', help='redo already-promoted videos')
    pr.add_argument('--dry-run', action='store_true', help='only count')
    args = p.parse_args()

    with open(args.config) as f:
        config = yaml.safe_load(f)
    db = DatabaseManager(config)
    db.full_config = config
    sv2.ensure_indexes(db)

    {'sample': cmd_sample, 'one': cmd_one, 'submit': cmd_submit,
     'collect': cmd_collect, 'status': cmd_status,
     'promote': cmd_promote}[args.cmd](db, args)


if __name__ == '__main__':
    main()
