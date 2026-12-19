const COINDCX_TICKER_URL = 'https://api.coindcx.com/exchange/ticker';
const COINDCX_MARKETS_URL = 'https://api.coindcx.com/exchange/v1/markets_details';
const COINDCX_BOOK_URL = 'https://api.coindcx.com/market_data/orderbook?pair=';
const COINDCX_BOOK_FALLBACK = 'https://public.coindcx.com/market_data/orderbook?pair=';

const MARKETS_KV_KEY = 'coindcx_markets_v1';

const TICKER_CACHE_TTL_MS = 2 * 1000;
const BOOK_CACHE_TTL_MS = 1 * 1000;
const MARKETS_CACHE_TTL_MS = 12 * 60 * 60 * 1000;
const MARKETS_STALE_MAX_AGE_MS = 7 * 24 * 60 * 60 * 1000;
const MARKETS_KV_RECHECK_MS = 60 * 1000;
const BOOK_CACHE_MAX_ENTRIES = 200;

const TICKER_TIMEOUT_MS = 5000;
const BOOK_TIMEOUT_MS = 3500;
const BOOKS_BATCH_MAX = 12;
const TICKER_BASES_MAX = 40;
const MARKETS_TIMEOUT_MS = 8000;

const MAX_RETRIES = 2;
const BOOK_ATTEMPTS_PER_HOST = 1; // worst case ~7s for a book (client aborts at 17.5s)
const RETRY_DELAY_MS = 250;

// Moderate per-isolate request protection (burst-friendly for portfolio orderbook sweeps)
const IP_BUCKET_CAP = 60;
const IP_BUCKET_REFILL_PER_SEC = 3;
const ISOLATE_BUCKET_CAP = 120;
const ISOLATE_BUCKET_REFILL_PER_SEC = 6;
const THROTTLE_MAP_MAX = 500;

const CORS = {
  'Access-Control-Allow-Origin': '*',
  'Access-Control-Allow-Methods': 'GET, OPTIONS',
  'Access-Control-Allow-Headers': 'Content-Type',
  'Access-Control-Expose-Headers': 'X-Cache, Retry-After',
};

let tickerCache = null; // { body, contentType, cachedAt }
let marketsMemCache = null; // { body, contentType, updatedAt }
let marketsKvCheckedAt = 0;
const bookCache = new Map(); // pair -> { body, contentType, cachedAt }
const inFlight = new Map(); // cacheKey -> Promise<{ status, body, contentType, cacheStatus }>

const isolateBucket = { tokens: ISOLATE_BUCKET_CAP, lastAt: Date.now() };
const ipBuckets = new Map(); // ip -> { tokens, lastAt }

function jsonReply(body, status = 200, headers = {}) {
  return new Response(
    typeof body === 'string' ? body : JSON.stringify(body),
    {
      status,
      headers: {
        'Content-Type': 'application/json; charset=utf-8',
        'Cache-Control': 'no-store',
        ...CORS,
        ...headers,
      },
    }
  );
}

function rawReply({ status, body, contentType, cacheStatus = '', retryAfter = null }) {
  const headers = {
    'Content-Type': contentType || 'application/json; charset=utf-8',
    'Cache-Control': 'no-store',
    ...CORS,
  };
  if (cacheStatus) headers['X-Cache'] = cacheStatus;
  if (retryAfter) headers['Retry-After'] = String(retryAfter);

  return new Response(
    status === 204 || status === 304 ? null : body,
    { status, headers }
  );
}

function consumeBucket(bucket, cap, refillPerSec, now, cost = 1) {
  const elapsedSec = Math.max(0, (now - bucket.lastAt) / 1000);
  bucket.tokens = Math.min(cap, bucket.tokens + elapsedSec * refillPerSec);
  bucket.lastAt = now;
  if (bucket.tokens < cost) {
    return { ok: false, retryAfter: Math.max(1, Math.ceil((cost - bucket.tokens) / refillPerSec)) };
  }
  bucket.tokens -= cost;
  return { ok: true, retryAfter: 0 };
}

function checkThrottle(req, cost = 1) { // cost = upstream requests this call will make
  const now = Date.now();
  const iso = consumeBucket(isolateBucket, ISOLATE_BUCKET_CAP, ISOLATE_BUCKET_REFILL_PER_SEC, now, cost);
  if (!iso.ok) return iso;

  const ip = req.headers.get('CF-Connecting-IP');
  if (!ip) return { ok: true, retryAfter: 0 };

  let b = ipBuckets.get(ip);
  if (!b) {
    if (ipBuckets.size >= THROTTLE_MAP_MAX) {
      const oldestKey = ipBuckets.keys().next().value;
      ipBuckets.delete(oldestKey);
    }
    b = { tokens: IP_BUCKET_CAP, lastAt: now };
    ipBuckets.set(ip, b);
  }
  return consumeBucket(b, IP_BUCKET_CAP, IP_BUCKET_REFILL_PER_SEC, now, cost);
}

function isTransientStatus(status) {
  return status === 408 || status >= 500;
}

function isOrderBookFallbackStatus(status) {
  return status === 404 || status === 408 || status === 429 || status >= 500;
}

async function fetchOnce(url, timeoutMs) {
  const controller = new AbortController();
  const timeoutId = setTimeout(() => controller.abort(), timeoutMs);

  try {
    const response = await fetch(url, {
      signal: controller.signal,
      headers: {
        'Accept': 'application/json',
        'User-Agent': 'Mozilla/5.0 (CryptoTools-Worker/4.0)',
      },
    });
    const body = await response.text();
    return {
      status: response.status,
      ok: response.ok,
      contentType: response.headers.get('Content-Type') || 'application/json; charset=utf-8',
      retryAfter: response.headers.get('Retry-After'),
      body,
    };
  } finally {
    clearTimeout(timeoutId);
  }
}

async function fetchWithRetry(url, timeoutMs, maxAttempts = MAX_RETRIES) {
  let lastError = null;
  let lastRes = null;

  for (let attempt = 1; attempt <= maxAttempts; attempt++) {
    try {
      const res = await fetchOnce(url, timeoutMs);
      if (res.ok || !isTransientStatus(res.status)) {
        return res;
      }
      lastRes = res;
    } catch (err) {
      lastError = err;
    }
    if (attempt < maxAttempts) {
      await new Promise((r) => setTimeout(r, RETRY_DELAY_MS));
    }
  }

  if (lastRes) return lastRes;
  throw lastError || new Error('Upstream fetch failed');
}

function coalesce(key, fn) {
  const existing = inFlight.get(key);
  if (existing) return existing;

  const promise = Promise.resolve()
    .then(fn)
    .finally(() => {
      if (inFlight.get(key) === promise) {
        inFlight.delete(key);
      }
    });

  inFlight.set(key, promise);
  return promise;
}

async function getTicker() {
  const now = Date.now();
  if (tickerCache && now - tickerCache.cachedAt < TICKER_CACHE_TTL_MS) {
    return {
      status: 200,
      body: tickerCache.body,
      contentType: tickerCache.contentType,
      cacheStatus: 'HIT',
    };
  }

  return coalesce('ticker', async () => {
    const checkNow = Date.now();
    if (tickerCache && checkNow - tickerCache.cachedAt < TICKER_CACHE_TTL_MS) {
      return {
        status: 200,
        body: tickerCache.body,
        contentType: tickerCache.contentType,
        cacheStatus: 'HIT',
      };
    }

    const res = await fetchWithRetry(COINDCX_TICKER_URL, TICKER_TIMEOUT_MS, MAX_RETRIES);
    if (!res.ok) {
      return {
        status: res.status,
        body: res.body,
        contentType: res.contentType,
        cacheStatus: 'BYPASS',
        retryAfter: res.retryAfter,
      };
    }

    let parsed;
    try {
      parsed = JSON.parse(res.body);
    } catch {
      throw new Error('Invalid CoinDCX ticker JSON');
    }
    if (!Array.isArray(parsed)) {
      throw new Error('Unexpected CoinDCX ticker structure');
    }

    tickerCache = {
      body: res.body,
      contentType: res.contentType,
      cachedAt: Date.now(),
    };

    return {
      status: 200,
      body: res.body,
      contentType: res.contentType,
      cacheStatus: 'MISS',
    };
  });
}

function setBookCache(pair, entry) {
  const now = Date.now();
  if (bookCache.size >= BOOK_CACHE_MAX_ENTRIES) {
    for (const [k, v] of bookCache) {
      if (now - v.cachedAt >= BOOK_CACHE_TTL_MS) bookCache.delete(k);
    }
    if (bookCache.size >= BOOK_CACHE_MAX_ENTRIES) {
      const oldestKey = bookCache.keys().next().value;
      bookCache.delete(oldestKey);
    }
  }
  bookCache.set(pair, entry);
}

async function getOrderBook(pair) {
  const now = Date.now();
  const cached = bookCache.get(pair);
  if (cached && now - cached.cachedAt < BOOK_CACHE_TTL_MS) {
    return {
      status: 200,
      body: cached.body,
      contentType: cached.contentType,
      cacheStatus: 'HIT',
    };
  }
  if (cached) bookCache.delete(pair);

  return coalesce(`book:${pair}`, async () => {
    const checkNow = Date.now();
    const recheck = bookCache.get(pair);
    if (recheck && checkNow - recheck.cachedAt < BOOK_CACHE_TTL_MS) {
      return {
        status: 200,
        body: recheck.body,
        contentType: recheck.contentType,
        cacheStatus: 'HIT',
      };
    }

    const encodedPair = encodeURIComponent(pair);
    let res = null;

    try {
      const primary = await fetchWithRetry(
        COINDCX_BOOK_URL + encodedPair,
        BOOK_TIMEOUT_MS,
        BOOK_ATTEMPTS_PER_HOST
      );
      if (!isOrderBookFallbackStatus(primary.status)) {
        res = primary;
      }
    } catch (e) {
      console.warn('CoinDCX book primary host failed', pair, e?.message);
    }

    if (!res) {
      res = await fetchWithRetry(
        COINDCX_BOOK_FALLBACK + encodedPair,
        BOOK_TIMEOUT_MS,
        BOOK_ATTEMPTS_PER_HOST
      );
    }

    if (!res.ok) {
      return {
        status: res.status,
        body: res.body,
        contentType: res.contentType,
        cacheStatus: 'BYPASS',
        retryAfter: res.retryAfter,
      };
    }

    let parsed;
    try {
      parsed = JSON.parse(res.body);
    } catch {
      throw new Error('Invalid CoinDCX order book JSON');
    }
    if (!parsed || typeof parsed !== 'object') {
      throw new Error('Unexpected CoinDCX order book structure');
    }

    setBookCache(pair, {
      body: res.body,
      contentType: res.contentType,
      cachedAt: Date.now(),
    });

    return {
      status: 200,
      body: res.body,
      contentType: res.contentType,
      cacheStatus: 'MISS',
    };
  });
}

function validateMarketsCacheRecord(record) {
  if (!record || typeof record !== 'object') return null;
  const updatedAt = Number(record.updatedAt);
  if (!Number.isFinite(updatedAt) || typeof record.body !== 'string' || record.body.length < 2) {
    return null;
  }
  return {
    updatedAt,
    body: record.body,
    contentType: record.contentType || 'application/json; charset=utf-8',
  };
}

async function readMarketsCache(env) {
  const mem = validateMarketsCacheRecord(marketsMemCache);
  const now = Date.now();

  if (mem && (!env?.MARKET_DATA_KV || now - marketsKvCheckedAt < MARKETS_KV_RECHECK_MS)) {
    return mem;
  }

  let kv = null;
  if (env?.MARKET_DATA_KV) {
    try {
      const raw = await env.MARKET_DATA_KV.get(MARKETS_KV_KEY);
      if (raw) kv = validateMarketsCacheRecord(JSON.parse(raw));
    } catch (e) {
      console.warn('Markets KV read failed', e?.message);
    }
    marketsKvCheckedAt = Date.now();
  }

  if (!kv) return mem;
  if (!mem) return kv;
  return kv.updatedAt >= mem.updatedAt ? kv : mem;
}

async function getMarkets(env, ctx) {
  const now = Date.now();
  const cached = await readMarketsCache(env);

  if (cached && now - cached.updatedAt < MARKETS_CACHE_TTL_MS) {
    marketsMemCache = cached;
    return {
      status: 200,
      body: cached.body,
      contentType: cached.contentType,
      cacheStatus: 'HIT',
    };
  }

  return coalesce('markets', async () => {
    const checkNow = Date.now();
    const recheck = await readMarketsCache(env);
    if (recheck && checkNow - recheck.updatedAt < MARKETS_CACHE_TTL_MS) {
      marketsMemCache = recheck;
      return {
        status: 200,
        body: recheck.body,
        contentType: recheck.contentType,
        cacheStatus: 'HIT',
      };
    }

    try {
      const res = await fetchWithRetry(COINDCX_MARKETS_URL, MARKETS_TIMEOUT_MS, MAX_RETRIES);
      if (!res.ok) {
        throw new Error(`CoinDCX markets HTTP ${res.status}`);
      }

      let parsed;
      try {
        parsed = JSON.parse(res.body);
      } catch {
        throw new Error('Invalid CoinDCX markets JSON');
      }
      if (!Array.isArray(parsed) || parsed.length === 0) {
        throw new Error('Unexpected CoinDCX markets response');
      }

      const payload = {
        updatedAt: Date.now(),
        body: res.body,
        contentType: res.contentType,
      };
      marketsMemCache = payload;

      if (env?.MARKET_DATA_KV) {
        const kvWrite = env.MARKET_DATA_KV.put(
          MARKETS_KV_KEY,
          JSON.stringify(payload)
        ).catch((e) => console.warn('Markets KV write failed', e?.message));
        if (ctx?.waitUntil) ctx.waitUntil(kvWrite);
        else await kvWrite;
      }

      return {
        status: 200,
        body: payload.body,
        contentType: payload.contentType,
        cacheStatus: 'MISS',
      };
    } catch (error) {
      const fallback = [cached, recheck]
        .filter(Boolean)
        .sort((a, b) => b.updatedAt - a.updatedAt)[0] || null;
      const fallbackAge = fallback ? Date.now() - fallback.updatedAt : Infinity;
      if (fallback && fallbackAge >= 0 && fallbackAge <= MARKETS_STALE_MAX_AGE_MS) {
        marketsMemCache = fallback;
        return {
          status: 200,
          body: fallback.body,
          contentType: fallback.contentType,
          cacheStatus: 'STALE',
        };
      }
      if (fallback) {
        throw new Error('CoinDCX markets unavailable and cached metadata is older than 7 days');
      }
      throw error;
    }
  });
}

export default {
  fetch: (req, env, ctx) => handle(req, env, ctx),
};

async function handle(req, env, ctx) {
  {
    if (req.method === 'OPTIONS') {
      return new Response(null, { status: 204, headers: CORS });
    }

    if (req.method !== 'GET') {
      return jsonReply({ error: 'Method not allowed' }, 405);
    }

    const throttle = checkThrottle(req);
    if (!throttle.ok) {
      return jsonReply(
        { error: 'Too many requests' },
        429,
        { 'Retry-After': String(throttle.retryAfter) }
      );
    }

    const url = new URL(req.url);
    const path = url.pathname.replace(/\/+$/, '') || '/';

    try {
      if (path === '/coindcx-ticker') {
        const rawBases = url.searchParams.get('bases');
        let want = null;
        if (rawBases !== null) {
          const bases = rawBases.toUpperCase().split(',').map((x) => x.trim()).filter(Boolean);
          if (!bases.length || bases.length > TICKER_BASES_MAX || !bases.every((b) => /^[A-Z0-9]{1,15}$/.test(b))) {
            return jsonReply({ error: 'Invalid bases' }, 400);
          }
          want = new Set(bases);
        }
        const result = await getTicker();
        if (result.status !== 200 || !want) return rawReply(result);
        const rows = JSON.parse(result.body).filter((r) => {
          const m = String(r?.market || '');
          return m.endsWith('INR') && want.has(m.slice(0, -3));
        });
        return rawReply({ ...result, body: JSON.stringify(rows) });
      }

      if (path === '/coindcx-books') {
        const pairs = [...new Set((url.searchParams.get('pairs') || '').split(',').map((x) => x.trim()).filter(Boolean))];
        if (!pairs.length || pairs.length > BOOKS_BATCH_MAX || !pairs.every((p) => /^[A-Za-z0-9_-]{3,40}$/.test(p))) {
          return jsonReply({ error: 'Invalid pairs' }, 400);
        }
        const extra = pairs.length > 1 ? checkThrottle(req, pairs.length - 1) : { ok: true }; // one batch = one upstream request per pair
        if (!extra.ok) return jsonReply({ error: 'Too many requests', retryAfter: extra.retryAfter }, 429, { 'Retry-After': String(extra.retryAfter) });
        const results = await Promise.all(pairs.map((p) => getOrderBook(p).catch((e) => ({ status: 502, body: '', error: e?.message }))));
        const parts = pairs.map((p, i) => {
          const r = /** @type {any} */ (results[i]);
          const detail = r.status === 200 ? `{"s":200,"b":${r.body}}` : JSON.stringify({ s: r.status, ...(r.error ? { e: r.error } : {}), ...(r.retryAfter ? { ra: r.retryAfter } : {}) });
          return `${JSON.stringify(p)}:${detail}`;
        });
        return rawReply({ status: 200, body: `{${parts.join(',')}}`, contentType: 'application/json; charset=utf-8', cacheStatus: 'BATCH' });
      }

      if (path === '/coindcx-markets') {
        const result = await getMarkets(env, ctx);
        const r = rawReply(result);
        if (result.status === 200) r.headers.set('Cache-Control', 'public, max-age=300');
        return r;
      }

      if (path === '/coindcx-book') {
        const pair = (url.searchParams.get('pair') || '').trim();
        if (!/^[A-Za-z0-9_-]{3,40}$/.test(pair)) {
          return jsonReply({ error: 'Invalid pair' }, 400);
        }
        const result = await getOrderBook(pair);
        return rawReply(result);
      }

      return jsonReply(
        {
          error: 'Not found',
          routes: [
            '/coindcx-markets',
            '/coindcx-ticker[?bases=A,B]',
            '/coindcx-books?pairs=A,B',
            '/coindcx-book?pair=...',
          ],
        },
        404
      );
    } catch (error) {
      return jsonReply(
        { error: error?.message || 'Upstream fetch failed' },
        502
      );
    }
  }
}
