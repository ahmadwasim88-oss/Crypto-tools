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
const BOOK_TIMEOUT_MS = 4000;
const MARKETS_TIMEOUT_MS = 8000;

const MAX_RETRIES = 2;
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

function rawReply({ status, body, contentType, cacheStatus }) {
  const headers = {
    'Content-Type': contentType || 'application/json; charset=utf-8',
    'Cache-Control': 'no-store',
    ...CORS,
  };
  if (cacheStatus) headers['X-Cache'] = cacheStatus;

  return new Response(
    status === 204 || status === 304 ? null : body,
    { status, headers }
  );
}

function consumeBucket(bucket, cap, refillPerSec, now) {
  const elapsedSec = Math.max(0, (now - bucket.lastAt) / 1000);
  bucket.tokens = Math.min(cap, bucket.tokens + elapsedSec * refillPerSec);
  bucket.lastAt = now;
  if (bucket.tokens < 1) {
    return { ok: false, retryAfter: Math.max(1, Math.ceil((1 - bucket.tokens) / refillPerSec)) };
  }
  bucket.tokens -= 1;
  return { ok: true, retryAfter: 0 };
}

function checkThrottle(req) {
  const now = Date.now();
  const iso = consumeBucket(isolateBucket, ISOLATE_BUCKET_CAP, ISOLATE_BUCKET_REFILL_PER_SEC, now);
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
  return consumeBucket(b, IP_BUCKET_CAP, IP_BUCKET_REFILL_PER_SEC, now);
}

function isTransientStatus(status) {
  return status === 408 || status === 429 || status >= 500;
}

function isOrderBookFallbackStatus(status) {
  return status === 404 || status === 408 || status >= 500;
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
        MAX_RETRIES
      );
      if (!isOrderBookFallbackStatus(primary.status)) {
        res = primary;
      }
    } catch {}

    if (!res) {
      res = await fetchWithRetry(
        COINDCX_BOOK_FALLBACK + encodedPair,
        BOOK_TIMEOUT_MS,
        MAX_RETRIES
      );
    }

    if (!res.ok) {
      return {
        status: res.status,
        body: res.body,
        contentType: res.contentType,
        cacheStatus: 'BYPASS',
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
    } catch {}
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
        ).catch(() => {});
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
  async fetch(req, env, ctx) {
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
        const result = await getTicker();
        return rawReply(result);
      }

      if (path === '/coindcx-markets') {
        const result = await getMarkets(env, ctx);
        return rawReply(result);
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
            '/coindcx-ticker',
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
  },
};