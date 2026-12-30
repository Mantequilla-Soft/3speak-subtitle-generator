"""
The author's own subtitles as the source of every translation.

A creator can write the subtitles of their video themselves (the uploader's
subtitle editor), in a language they pick. The checker stores that track like
any author edit, `subtitles.<lang>` plus an author record in
`subtitle_edits.<lang>`, and marks it as the source on the video's rows (the
embed permlink's row, which is ours, and the Hive post's row):

    subtitle_source: { lang, cid, at, by }

For such a video every other language is translated from the author's lines,
with the author's timing, instead of from the Whisper transcript. Two rules:

- a language with an author record in `subtitle_edits` is never written over:
  the author's own words win, whatever we could make;
- `subtitle_from.<lang>` records the source file a translation was made from,
  so a later edit of the source (a new CID) translates again, and a run that
  finds nothing new does nothing.

Everything here is plain data in, data out (plus one HTTP fetch), so it can be
tested without a database or a model.
"""

import logging
import re
from datetime import datetime
from typing import Any, Callable, Dict, Iterable, List, Optional, Set

import requests

logger = logging.getLogger(__name__)

# A bare CIDv0 or base32 CIDv1: nothing else is ever put into a URL.
CID_RE = re.compile(r'^(?:Qm[1-9A-HJ-NP-Za-km-z]{44}|b[a-z2-7]{50,100})$')

# The checker caps an author's track at 1 MB of SRT.
MAX_SRT_BYTES = 2 * 1024 * 1024

# Where the author's file is read from after the IPFS node next door: the
# checker's subtitle proxy (it asks the node that pinned the file first), then
# the configured gateways. `{cid}` is replaced.
DEFAULT_FETCH_URLS = ['https://checker.3speak.tv/subtitle-proxy/{cid}']

# What the generator reads of a subtitle row to decide.
ROW_FIELDS = {
    'subtitles': 1, 'subtitle_edits': 1, 'subtitle_source': 1, 'subtitle_from': 1,
    'processing_seconds': 1, 'video_duration_seconds': 1, '_id': 0,
}

_TIME_RE = re.compile(r'(\d+):(\d{1,2}):(\d{1,2})(?:[,.](\d{1,3}))?')


def _seconds(match: 're.Match') -> float:
    h, m, s, ms = match.groups()
    return int(h) * 3600 + int(m) * 60 + int(s) + int((ms or '0').ljust(3, '0')) / 1000


def parse_srt(text: Optional[str]) -> List[Dict[str, Any]]:
    """
    SRT text -> [{'start', 'end', 'text'}] by start time.

    Tolerant of what people's editors write: a byte-order mark, CRLF, a missing
    index line, '.' for ',' in times. A block without a valid time line or
    without text is skipped.
    """
    cues = []
    body = (text or '').replace('\ufeff', '').replace('\r\n', '\n').replace('\r', '\n')
    for block in re.split(r'\n\s*\n', body):
        lines = [line.strip() for line in block.split('\n')]
        for i, line in enumerate(lines):
            if '-->' not in line:
                continue
            left, _, right = line.partition('-->')
            start_m, end_m = _TIME_RE.search(left), _TIME_RE.search(right)
            if start_m and end_m:
                words = '\n'.join(l for l in lines[i + 1:] if l)
                start, end = _seconds(start_m), _seconds(end_m)
                if words and end >= start:
                    cues.append({'start': start, 'end': end, 'text': words})
            break
    cues.sort(key=lambda c: c['start'])
    return cues


def for_translation(cues: Iterable[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """One line of text per cue: a cue's two rows are one sentence to the model."""
    return [
        {'start': c['start'], 'end': c['end'], 'text': ' '.join(c['text'].split())}
        for c in cues
    ]


def pick_source(rows: Iterable[Optional[Dict[str, Any]]]) -> Optional[Dict[str, Any]]:
    """
    The author's source track from a video's rows (ours and the Hive post's), or
    None. The newest wins when both have one; a source whose language no longer
    points at that file on its row is stale and ignored.
    """
    best = None
    best_at = None
    for row in rows:
        if not row:
            continue
        src = row.get('subtitle_source')
        if not isinstance(src, dict):
            continue
        lang, cid = src.get('lang'), src.get('cid')
        if not isinstance(lang, str) or not isinstance(cid, str) or not CID_RE.match(cid):
            continue
        if (row.get('subtitles') or {}).get(lang) != cid:
            continue
        at = src.get('at') if isinstance(src.get('at'), datetime) else datetime.min
        if best is None or at > best_at:
            best, best_at = {'lang': lang, 'cid': cid, 'at': at}, at
    return best


def protected_languages(rows: Iterable[Optional[Dict[str, Any]]]) -> Set[str]:
    """Every language the author wrote or corrected on any of the video's rows."""
    langs = set()
    for row in rows:
        edits = (row or {}).get('subtitle_edits')
        if isinstance(edits, dict):
            langs.update(code for code, rec in edits.items() if rec)
    return langs


def plan_languages(targets: Iterable[str], source: Dict[str, Any],
                   protected: Set[str], made_from: Optional[Dict[str, Any]],
                   supported: Iterable[str]) -> List[str]:
    """
    The languages to translate the author's source into now: the targets, less
    the source's own language, less what the author wrote themselves, less what
    was already translated from this very file.
    """
    supported = set(supported)
    made_from = made_from if isinstance(made_from, dict) else {}
    out = []
    for code in targets:
        if code in out or code == source['lang'] or code in protected or code not in supported:
            continue
        if made_from.get(code) == source['cid']:
            continue
        out.append(code)
    return out


def fetch_srt(cid: str, api_url: Optional[str], urls: Iterable[str],
              timeout: float = 30, http: Any = requests) -> Optional[str]:
    """
    The author's SRT file, or None when no source has it. The IPFS node next
    door first (the checker pins the file on its node), then each URL in order.
    Anything over the size cap, or anything that is not SRT (a gateway's error
    page), counts as a miss.
    """
    if not isinstance(cid, str) or not CID_RE.match(cid):
        return None
    attempts: List[Callable[[], Any]] = []
    if api_url:
        attempts.append(lambda: http.post(
            f"{api_url.rstrip('/')}/api/v0/cat", params={'arg': cid},
            timeout=timeout, stream=True))
    for url in urls:
        attempts.append(lambda u=url: http.get(u.format(cid=cid), timeout=timeout, stream=True))

    for attempt in attempts:
        try:
            r = attempt()
            try:
                if r.status_code != 200:
                    continue
                data = b''
                for chunk in r.iter_content(64 * 1024):
                    data += chunk
                    if len(data) > MAX_SRT_BYTES:
                        break
                if len(data) > MAX_SRT_BYTES:
                    logger.warning(f"  Author subtitles {cid}: over {MAX_SRT_BYTES} bytes, skipped")
                    return None
                text = data.decode('utf-8', errors='replace')
                if parse_srt(text):
                    return text
            finally:
                close = getattr(r, 'close', None)
                if close:
                    close()
        except Exception as e:  # one source down: the next one
            logger.debug(f"  Author subtitles {cid}: {e}")
    return None


def fetch_urls_from_config(config: Dict[str, Any]) -> List[str]:
    """The proxy URLs (author_subtitles.fetch_urls) and then every IPFS gateway."""
    own = (config.get('author_subtitles') or {}).get('fetch_urls') or DEFAULT_FETCH_URLS
    gateways = [g if g.endswith('/') else g + '/' for g in (config.get('ipfs') or {}).get('gateways') or []]
    return list(own) + [g + '{cid}' for g in gateways]
