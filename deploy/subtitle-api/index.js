import express from 'express'
import cors from 'cors'
import { connectDB, getCollection, getSummaries } from './db.js'

const app = express()
const PORT = process.env.API_PORT || 3300

// Meilisearch (3speak-subtitles stack). The key must be a search-only key,
// never the master key: it is only ever used server-side here.
const MEILI_URL = (process.env.MEILI_URL || 'http://3speak-meilisearch:7700').replace(/\/$/, '')
const MEILI_SEARCH_KEY = process.env.MEILI_SEARCH_KEY || ''
const MEILI_INDEX = process.env.MEILI_INDEX || 'videos'
const SEARCH_RATE_PER_MIN = parseInt(process.env.SEARCH_RATE_PER_MIN || '120', 10)

app.use(cors())
// Requests arrive via nginx on the host, i.e. from the docker bridge
// (private range): trust X-Forwarded-For from there only, so a client hitting
// the port directly can't spoof its IP for the rate limiter.
app.set('trust proxy', 'uniquelocal')

app.get('/health', (req, res) => {
  res.json({ status: 'ok', timestamp: new Date().toISOString() })
})

// ── Claude analysis (subtitles-summaries) ──────────────────────────────────

// Public part of a summary doc. Mirrors public_view() in
// 3speak-subtitles/src/summarizer_v2.py — keep the two in step. Curation
// signals (effort, promotional, origin, AI signs) are deliberately not exposed.
function publicView(doc) {
  if (!doc) return null
  const lang = doc.language || ''
  const summary = doc.summary || {}
  const en = summary.en || {}
  const orig = lang && lang !== 'en' ? (summary[lang] || {}) : {}
  const cl = doc.classification || {}
  return {
    version: doc.prompt_version || null,
    language: lang,
    content_kind: doc.content_kind || null,
    summary_short_en: en.short || '',
    summary_en: en.detailed || '',
    summary_short_original: orig.short || '',
    summary_original: orig.detailed || '',
    suggested_title: doc.suggested_title || { en: '', original: '' },
    topics: doc.topics || [],
    takeaways: doc.takeaways || [],
    chapters: doc.chapters || [],
    entities: (doc.entities || []).filter(e => e && typeof e === 'object'),
    countries: doc.countries || [],
    classification: {
      topics: cl.topics || [],
      format: cl.format || null,
      genre: cl.genre || null,
      sensitive: cl.sensitive || [],
      kids_safe: cl.kids_safe ?? null,
    },
  }
}

const ANALYSIS_PROJECTION = { _id: 0, curation: 0, usage: 0, error: 0 }

// Embed/audio videos are addressed by their hive_permlink on the frontend.
async function findAnalysis(author, permlink) {
  const col = getSummaries()
  const have = { 'summary.en.short': { $exists: true } }
  const doc = await col.findOne({ author, permlink, ...have }, { projection: ANALYSIS_PROJECTION })
    || await col.findOne({ author, hive_permlink: permlink, ...have }, { projection: ANALYSIS_PROJECTION })
  return publicView(doc)
}

// ── Search (Meilisearch) ───────────────────────────────────────────────────

const HIT_FIELDS = [
  'author', 'permlink', 'hive_permlink', 'url', 'title', 'suggested_title_en',
  'language', 'content_kind', 'summary_short_en', 'summary_short_orig',
  'topics', 'taxonomy', 'format', 'genre', 'countries', 'has_chapters', 'created_ts',
]
const PUBLIC_FACETS = ['taxonomy', 'language', 'format', 'countries']

// Whitelisted filter params: name -> [meili attribute, value pattern].
// Values are validated against the pattern, so they can be quoted safely.
const FILTERS = {
  lang:    ['language', /^[a-z]{2,3}$/],
  topic:   ['taxonomy', /^[a-z][a-z-]{1,29}$/],
  format:  ['format', /^[a-z][a-z-]{1,29}$/],
  genre:   ['genre', /^[a-z][a-z-]{1,29}$/],
  author:  ['author', /^[a-z0-9][a-z0-9.-]{1,15}$/],
  country: ['countries', /^[A-Z]{2}$/],
}

class BadRequest extends Error {}

function buildFilter(query) {
  const clauses = []
  for (const [param, [attr, pattern]] of Object.entries(FILTERS)) {
    if (query[param] === undefined || query[param] === '') continue
    // Comma-separated values are OR'ed: ?topic=music,gaming
    const values = String(query[param]).split(',').map(v => v.trim()).filter(Boolean)
      .map(v => (param === 'country' ? v.toUpperCase() : v.toLowerCase()))
    if (!values.length || values.length > 10) throw new BadRequest(`bad ${param}`)
    for (const v of values) if (!pattern.test(v)) throw new BadRequest(`bad ${param}: ${v}`)
    clauses.push(values.map(v => `${attr} = "${v}"`).join(' OR '))
  }
  if (query.kids_safe === '1' || query.kids_safe === 'true') clauses.push('kids_safe = true')
  if (query.has_chapters === '1' || query.has_chapters === 'true') clauses.push('has_chapters = true')
  if (query.exclude_sensitive === '1' || query.exclude_sensitive === 'true') clauses.push('sensitive IS EMPTY')
  for (const [param, op] of [['since', '>='], ['until', '<=']]) {
    if (!query[param]) continue
    const raw = String(query[param])
    const ts = /^\d+$/.test(raw) ? parseInt(raw, 10) : Math.floor(Date.parse(raw) / 1000)
    if (!Number.isFinite(ts)) throw new BadRequest(`bad ${param}`)
    clauses.push(`created_ts ${op} ${ts}`)
  }
  return clauses.map(c => `(${c})`)
}

function intParam(value, def, min, max, name) {
  if (value === undefined || value === '') return def
  const n = parseInt(value, 10)
  if (!Number.isFinite(n) || n < min || n > max) throw new BadRequest(`${name} must be ${min}-${max}`)
  return n
}

// Minimal fixed-window rate limit per client IP (no extra dependency).
const hits = new Map()
setInterval(() => {
  const now = Date.now()
  for (const [ip, h] of hits) if (h.reset < now) hits.delete(ip)
}, 60_000).unref()

function rateLimit(req, res, next) {
  const now = Date.now()
  const h = hits.get(req.ip)
  if (!h || h.reset < now) {
    hits.set(req.ip, { count: 1, reset: now + 60_000 })
    return next()
  }
  if (++h.count > SEARCH_RATE_PER_MIN) {
    res.set('Retry-After', String(Math.ceil((h.reset - now) / 1000)))
    return res.status(429).json({ error: 'Too many requests' })
  }
  next()
}

async function search(req, res) {
  try {
    if (!MEILI_SEARCH_KEY) return res.status(503).json({ error: 'Search not configured' })
    const q = String(req.query.q || '').slice(0, 200)
    const limit = intParam(req.query.limit, 20, 1, 50, 'limit')
    const offset = intParam(req.query.offset, 0, 0, 1000, 'offset')
    const sortParam = String(req.query.sort || (q ? 'relevance' : 'newest'))
    const sort = { relevance: undefined, newest: ['created_ts:desc'], oldest: ['created_ts:asc'] }
    if (!(sortParam in sort)) throw new BadRequest('sort must be relevance, newest or oldest')

    const body = {
      q,
      limit,
      offset,
      filter: buildFilter(req.query),
      attributesToRetrieve: HIT_FIELDS,
    }
    if (sort[sortParam]) body.sort = sort[sortParam]
    if (req.query.facets === '1' || req.query.facets === 'true') body.facets = PUBLIC_FACETS

    const r = await fetch(`${MEILI_URL}/indexes/${MEILI_INDEX}/search`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${MEILI_SEARCH_KEY}` },
      body: JSON.stringify(body),
      signal: AbortSignal.timeout(5000),
    })
    if (!r.ok) {
      console.error('[subtitle-api] Meilisearch error:', r.status, (await r.text()).slice(0, 300))
      return res.status(502).json({ error: 'Search backend error' })
    }
    const data = await r.json()
    res.set('Cache-Control', 'public, max-age=60')
    res.json({
      query: q,
      total: data.estimatedTotalHits ?? data.totalHits ?? 0,
      limit,
      offset,
      // display_title: the real title, or Claude's suggestion when the real
      // one is a file name / ID / empty.
      hits: data.hits.map(h => ({ ...h, display_title: h.suggested_title_en || h.title })),
      ...(data.facetDistribution ? { facets: data.facetDistribution } : {}),
    })
  } catch (err) {
    if (err instanceof BadRequest) return res.status(400).json({ error: err.message })
    console.error('[subtitle-api] Search error:', err.message)
    res.status(503).json({ error: 'Search unavailable' })
  }
}

// Registered before the /subtitles/:author/:permlink routes. /subtitles/search
// works through the existing nginx `location /subtitles/`; /search needs its
// own nginx location.
app.get('/subtitles/search', rateLimit, search)
app.get('/search', rateLimit, search)

// ── Subtitles ──────────────────────────────────────────────────────────────

app.get('/subtitles/:author/:permlink', async (req, res) => {
  try {
    const { author, permlink } = req.params
    const doc = await getCollection().findOne({ author, permlink })

    if (!doc || !doc.subtitles || Object.keys(doc.subtitles).length === 0) {
      return res.status(404).json({ error: 'No subtitles found' })
    }

    const result = Object.entries(doc.subtitles).map(([lang, cid]) => ({ lang, cid }))
    res.json(result)
  } catch (err) {
    console.error('[subtitle-api] Error:', err.message)
    res.status(500).json({ error: 'Internal server error' })
  }
})

// All-in-one: subtitles + summary + title translations + meta CID + analysis
app.get('/subtitles/:author/:permlink/full', async (req, res) => {
  try {
    const { author, permlink } = req.params
    const [doc, analysis] = await Promise.all([
      getCollection().findOne(
        { author, permlink },
        { projection: { _id: 0, subtitles: 1, summary_en: 1, title_translations: 1, meta_cid: 1 } },
      ),
      findAnalysis(author, permlink),
    ])

    if (!doc && !analysis) return res.status(404).json({ error: 'No subtitles found' })

    const subtitles = doc?.subtitles
      ? Object.entries(doc.subtitles).map(([lang, cid]) => ({ lang, cid }))
      : []
    res.json({
      subtitles,
      summary_en: doc?.summary_en || analysis?.summary_en || null,
      title_translations: doc?.title_translations || null,
      meta_cid: doc?.meta_cid || null,
      analysis,
    })
  } catch (err) {
    console.error('[subtitle-api] Error:', err.message)
    res.status(500).json({ error: 'Internal server error' })
  }
})

// Just the meta (summary + titles + analysis), no subtitles
app.get('/subtitles/:author/:permlink/meta', async (req, res) => {
  try {
    const { author, permlink } = req.params
    const [doc, analysis] = await Promise.all([
      getCollection().findOne(
        { author, permlink },
        { projection: { _id: 0, summary_en: 1, title_translations: 1, meta_cid: 1 } },
      ),
      findAnalysis(author, permlink),
    ])

    if (!analysis && (!doc || (!doc.summary_en && !doc.title_translations))) {
      return res.status(404).json({ error: 'No metadata found' })
    }

    res.json({
      summary_en: doc?.summary_en || analysis?.summary_en || null,
      title_translations: doc?.title_translations || null,
      meta_cid: doc?.meta_cid || null,
      analysis,
    })
  } catch (err) {
    console.error('[subtitle-api] Error:', err.message)
    res.status(500).json({ error: 'Internal server error' })
  }
})

async function start() {
  await connectDB()

  app.listen(PORT, '0.0.0.0', () => {
    console.log(`[subtitle-api] Listening on port ${PORT}`)
  })
}

start().catch(err => {
  console.error('[subtitle-api] Failed to start:', err)
  process.exit(1)
})
