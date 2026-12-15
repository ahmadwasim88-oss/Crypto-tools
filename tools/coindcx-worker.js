
const COINDCX_TICKER_URL = 'https://api.coindcx.com/exchange/ticker';
const COINDCX_MARKETS_URL = 'https://api.coindcx.com/exchange/v1/markets_details';
const COINDCX_BOOK_URL = 'https://api.coindcx.com/market_data/orderbook?pair=';
const COINDCX_BOOK_FALLBACK = 'https://public.coindcx.com/market_data/orderbook?pair=';

const KV_KEY = 'usdt_inr_latest';

const CACHE_TTL_MS = 4 * 60 * 1000;
const MAX_STALE_MS = 60 * 60 * 1000;

const RATE_TIMEOUT_MS = 3000;
const PROXY_TIMEOUT_MS = 4000;
const RATE_RETRIES = 2;
const RETRY_DELAY_MS = 400;

const CORS = {
  'Access-Control-Allow-Origin': '*',
  'Access-Control-Allow-Methods': 'GET, OPTIONS',
  'Access-Control-Allow-Headers': 'Content-Type',
};

let memCache = null;

function reply(body, status = 200, headers = {}) {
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

async function fetchWithTimeout(url, timeoutMs = 4000) {
  const controller = new AbortController();
  const timeoutId = setTimeout(() => controller.abort(), timeoutMs);

  try {
    const response = await fetch(url, {
      signal: controller.signal,
      headers: {
        'Accept': 'application/json',
        'User-Agent': 'Mozilla/5.0 (CryptoTools-Worker/3.0)',
      },
    });

    const body = await response.text();

    return {
      status: response.status,
      ok: response.ok,
      contentType: response.headers.get('Content-Type'),
      body,
    };
  } finally {
    clearTimeout(timeoutId);
  }
}

async function proxyFetch(url, timeoutMs = PROXY_TIMEOUT_MS) {
  const result = await fetchWithTimeout(url, timeoutMs);

  return new Response(
    result.status === 204 || result.status === 304
      ? null
      : result.body,
    {
      status: result.status,
      headers: {
        'Content-Type':
          result.contentType || 'application/json; charset=utf-8',
        'Cache-Control': 'no-store',
        ...CORS,
      },
    }
  );
}

function validateCachedRate(data, now = Date.now()) {
  if (!data || typeof data !== 'object') return null;

  const rate = Number(data.usdtInr);
  const updatedMs = Date.parse(data.updatedAt);

  if (!Number.isFinite(rate) || rate < 50 || rate > 300) {
    return null;
  }

  if (!Number.isFinite(updatedMs)) {
    return null;
  }

  const age = now - updatedMs;

  if (age < 0 || age > MAX_STALE_MS) {
    return null;
  }

  if (data.source !== 'CoinDCX') {
    return null;
  }

  return {
    usdtInr: rate,
    source: 'CoinDCX',
    updatedAt: new Date(updatedMs).toISOString().replace(/\.\d{3}Z$/, 'Z'),
  };
}

async function readCachedRate(env) {
  const now = Date.now();
  let kvCache = null;

  if (env?.USDT_RATE_KV) {
    try {
      const raw = await env.USDT_RATE_KV.get(KV_KEY);

      if (raw) {
        kvCache = validateCachedRate(JSON.parse(raw), now);
      }
    } catch {}
  }

  const memoryCache = validateCachedRate(memCache, now);

  if (!kvCache) return memoryCache;
  if (!memoryCache) return kvCache;

  return Date.parse(kvCache.updatedAt) >= Date.parse(memoryCache.updatedAt)
    ? kvCache
    : memoryCache;
}

async function fetchCoinDCXUsdtInr() {
  let lastError;

  for (let attempt = 1; attempt <= RATE_RETRIES; attempt++) {
    try {
      const result = await fetchWithTimeout(
        COINDCX_TICKER_URL,
        RATE_TIMEOUT_MS
      );

      if (!result.ok) {
        throw new Error(`CoinDCX HTTP ${result.status}`);
      }

      let tickers;

      try {
        tickers = JSON.parse(result.body);
      } catch {
        throw new Error('Invalid CoinDCX ticker JSON');
      }

      if (!Array.isArray(tickers)) {
        throw new Error('Unexpected CoinDCX response');
      }

      const pair = tickers.find(
        (ticker) => ticker?.market === 'USDTINR'
      );

      const rate = Number(pair?.last_price);

      if (!Number.isFinite(rate) || rate < 50 || rate > 300) {
        throw new Error(`Invalid USDTINR rate: ${rate}`);
      }

      return {
        usdtInr: rate,
        source: 'CoinDCX',
        updatedAt: new Date().toISOString().replace(/\.\d{3}Z$/, 'Z'),
      };
    } catch (error) {
      lastError = error;

      if (attempt < RATE_RETRIES) {
        await new Promise((resolve) => setTimeout(resolve, RETRY_DELAY_MS));
      }
    }
  }

  throw lastError || new Error('Failed to retrieve USDTINR rate');
}

async function getUsdtInr(env) {
  const now = Date.now();
  const cached = await readCachedRate(env);

  if (cached) {
    const updatedMs = Date.parse(cached.updatedAt);

    if (now - updatedMs < CACHE_TTL_MS) {
      memCache = cached;
      return cached;
    }
  }

  try {
    const payload = await fetchCoinDCXUsdtInr();

    memCache = payload;

    if (env?.USDT_RATE_KV) {
      try {
        await env.USDT_RATE_KV.put(
          KV_KEY,
          JSON.stringify(payload)
        );
      } catch {}
    }

    return payload;
  } catch (error) {
    if (cached) {
      memCache = cached;
      return cached;
    }

    throw error;
  }
}

function isOrderBookFallbackStatus(status) {
  return status === 404 || status === 408 || status >= 500;
}

async function fetchOrderBook(pair) {
  const encodedPair = encodeURIComponent(pair);

  try {
    const primary = await proxyFetch(
      COINDCX_BOOK_URL + encodedPair,
      PROXY_TIMEOUT_MS
    );

    if (!isOrderBookFallbackStatus(primary.status)) {
      return primary;
    }
  } catch {}

  return await proxyFetch(
    COINDCX_BOOK_FALLBACK + encodedPair,
    PROXY_TIMEOUT_MS
  );
}

export default {
  async scheduled(controller, env, ctx) {
    ctx.waitUntil(
      getUsdtInr(env).catch(() => {})
    );
  },

  async fetch(req, env) {
    if (req.method === 'OPTIONS') {
      return new Response(null, {
        status: 204,
        headers: CORS,
      });
    }

    if (req.method !== 'GET') {
      return reply(
        { error: 'Method not allowed' },
        405
      );
    }

    const url = new URL(req.url);
    const path = url.pathname.replace(/\/+$/, '') || '/';

    try {
      if (path === '/' || path === '/usdt-inr.json') {
        try {
          const data = await getUsdtInr(env);
          return reply(data);
        } catch (error) {
          return reply(
            {
              error: error?.message || 'Failed to fetch USDT rate',
            },
            502
          );
        }
      }

      if (path === '/coindcx-markets') {
        return await proxyFetch(
          COINDCX_MARKETS_URL,
          8000
        );
      }

      if (path === '/coindcx-ticker') {
        return await proxyFetch(
          COINDCX_TICKER_URL,
          5000
        );
      }

      if (path === '/coindcx-book') {
        const pair = (url.searchParams.get('pair') || '').trim();

        if (!/^[A-Za-z0-9_-]{3,40}$/.test(pair)) {
          return reply(
            { error: 'Invalid pair' },
            400
          );
        }

        return await fetchOrderBook(pair);
      }

      return reply(
        {
          error: 'Not found',
          routes: [
            '/usdt-inr.json',
            '/coindcx-markets',
            '/coindcx-ticker',
            '/coindcx-book?pair=...',
          ],
        },
        404
      );
    } catch (error) {
      return reply(
        {
          error: error?.message || 'Upstream fetch failed',
        },
        502
      );
    }
  },
};
